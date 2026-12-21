//! Where the workers of a parallel scan get their morsels, and how the threads of a scan end.

use crate::execution::batch::BatchStream;
use crate::execution::memory::MemoryTracker;
use crate::execution::pipeline::chunked::{
    ChunkFeed, Framer, StreamChunk, chunk_params, max_chunk_bytes, spawn_chunked_feeder,
};
use crate::execution::pipeline::progress::{OrderedExchange, Slots, Worker};
use crate::execution::pipeline::source::{MorselSplit, PipelineSource};
use crate::execution::types::StreamResult;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread::JoinHandle;

/// How a source is split among workers.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MorselPlan {
    pub(crate) workers: usize,
    /// `usize::MAX` for a stream, whose end only its framer finds.
    pub(crate) total: usize,
    pub(crate) bytes: usize,
    pub(crate) split: MorselSplit,
}

/// The morsels of a scan, for one worker.
#[derive(Clone)]
pub(crate) enum MorselFeed {
    /// Ranges of files, which any worker can open by number.
    Files {
        source: Arc<PipelineSource>,
        plan: MorselPlan,
    },
    /// Chunks of a stream, which arrive in order.
    Chunks(ChunkFeed),
}

/// A morsel that a worker has claimed. It is opened by the code that reports the morsel's errors:
/// a morsel that is claimed and never finished would keep the consumer waiting.
pub(crate) enum ClaimedMorsel {
    File(Arc<PipelineSource>, MorselPlan),
    Chunk(ChunkFeed, Box<StreamResult<StreamChunk>>),
}

impl ClaimedMorsel {
    pub(crate) fn open(self, id: usize, cancelled: &Arc<AtomicBool>) -> StreamResult<Box<dyn BatchStream>> {
        match self {
            ClaimedMorsel::File(source, plan) => {
                Ok(source.open_morsel(id, plan.total, plan.bytes, plan.split, cancelled.clone()))
            }
            ClaimedMorsel::Chunk(feed, chunk) => Ok(feed.open((*chunk)?, cancelled.clone())),
        }
    }
}

impl MorselFeed {
    /// The next morsel for this worker, waiting for the window; `None` if none is left to work on.
    pub(crate) fn next<S: Default>(&self, worker: &Worker<'_, S>) -> Option<(usize, ClaimedMorsel)> {
        match self {
            MorselFeed::Files { source, plan } => {
                let id = worker.claim()?;
                Some((id, ClaimedMorsel::File(source.clone(), *plan)))
            }
            MorselFeed::Chunks(feed) => {
                if worker.exchange().is_cancelled() {
                    return None;
                }
                let (id, chunk) = feed.next(|id| worker.admit(id))?;
                Some((id, ClaimedMorsel::Chunk(feed.clone(), Box::new(chunk))))
            }
        }
    }

    /// A first morsel for each worker that is about to start, claimed before any of them runs: one
    /// that starts late still has work, and the first to start does not take every morsel of a
    /// small input. Fewer than `workers` if the input or the window is smaller, and none of a
    /// stream, whose chunks come from the framer in order. Does not wait
    /// ([`OrderedExchange::claim_first`]).
    pub(crate) fn first<S: Default>(
        &self,
        exchange: &OrderedExchange<S>,
        workers: usize,
    ) -> impl Iterator<Item = (usize, ClaimedMorsel)> + use<S> {
        let claimed = match self {
            MorselFeed::Files { source, plan } => Some((exchange.claim_first(workers), source.clone(), *plan)),
            MorselFeed::Chunks(_) => None,
        };
        claimed
            .into_iter()
            .flat_map(|(morsels, source, plan)| morsels.map(move |id| (id, ClaimedMorsel::File(source.clone(), plan))))
    }

    /// Read no more input, though the scan may still work on what was read.
    pub(crate) fn end_input(&self) {
        if let MorselFeed::Chunks(feed) = self {
            feed.end_input();
        }
    }

    /// Record that a morsel failed. What comes after it is not needed, so nothing more is read.
    /// Returns whether it is the first failure in input order so far.
    pub(crate) fn fail<S: Default>(&self, exchange: &OrderedExchange<S>, slots: &mut Slots<S>, id: usize) -> bool {
        self.end_input();
        exchange.fail(slots, id)
    }
}

/// The threads of one scan.
#[derive(Default)]
pub(crate) struct ScanThreads {
    pub(crate) workers: Vec<JoinHandle<()>>,
    framer: Option<Framer>,
}

impl ScanThreads {
    /// The feed of `source`, with the framer started if it is a stream, whose end it reports to
    /// `exchange`.
    pub(crate) fn start_feed<S: Default + Send + 'static>(
        &mut self,
        source: PipelineSource,
        plan: MorselPlan,
        exchange: &Arc<OrderedExchange<S>>,
        memory: &MemoryTracker,
    ) -> StreamResult<MorselFeed> {
        let PipelineSource::ChunkedStream(source) = source else {
            return Ok(MorselFeed::Files {
                source: Arc::new(source),
                plan,
            });
        };
        let (chunk_bytes, capacity) = chunk_params(plan.bytes, plan.workers, memory);
        let exchange = exchange.clone();
        let (feed, framer) = spawn_chunked_feeder(
            source,
            chunk_bytes,
            max_chunk_bytes(chunk_bytes, memory),
            capacity,
            memory.clone(),
            Box::new(move |total| exchange.end_input(total)),
        )?;
        self.framer = Some(framer);
        Ok(MorselFeed::Chunks(feed))
    }

    /// End every thread of the scan. The caller has given up its own [`MorselFeed`] and has
    /// cancelled the exchange if the scan is not over, so no worker waits for the window or for
    /// room. Workers that wait for a chunk see the end of the channel, because the framer is
    /// stopped before anybody is waited for.
    pub(crate) fn stop(&mut self) {
        if let Some(framer) = &self.framer {
            framer.stop();
        }
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
        self.end_framer();
    }

    /// End the framer after the workers have ended.
    pub(crate) fn end_framer(&mut self) {
        if let Some(framer) = self.framer.take() {
            framer.end();
        }
    }
}
