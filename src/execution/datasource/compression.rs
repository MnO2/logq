//! Compression detection (extension + gzip/zstd magic bytes) and transparent stream opening.

use super::reader::{ReaderError, ReaderResult};
use flate2::read::MultiGzDecoder;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Compression {
    None,
    Gzip,
    Zstd,
}

fn extension_compression(path: &Path) -> Compression {
    match path.extension().and_then(|e| e.to_str()) {
        Some(ext) if ext.eq_ignore_ascii_case("gz") => Compression::Gzip,
        Some(ext) if ext.eq_ignore_ascii_case("zst") || ext.eq_ignore_ascii_case("zstd") => Compression::Zstd,
        _ => Compression::None,
    }
}

/// Returns true for both standard zstd data frames (`28 b5 2f fd`) and zstd skippable frames
/// (`50..=5f 2a 4d 18`, emitted at the start of `pzstd` multi-frame streams).
fn is_zstd_magic(magic: &[u8]) -> bool {
    magic.len() >= ZSTD_MAGIC.len()
        && (magic[..ZSTD_MAGIC.len()] == ZSTD_MAGIC
            || ((0x50..=0x5f).contains(&magic[0]) && magic[1] == 0x2a && magic[2] == 0x4d && magic[3] == 0x18))
}

pub(crate) fn is_compressed_magic(magic: &[u8]) -> bool {
    is_zstd_magic(magic) || (magic.len() >= GZIP_MAGIC.len() && magic[..GZIP_MAGIC.len()] == GZIP_MAGIC)
}

fn detect_compression(path: &Path, magic: &[u8]) -> Compression {
    if is_zstd_magic(magic) {
        Compression::Zstd
    } else if magic.len() >= GZIP_MAGIC.len() && magic[..GZIP_MAGIC.len()] == GZIP_MAGIC {
        Compression::Gzip
    } else {
        extension_compression(path)
    }
}

fn read_magic_prefix(reader: &mut impl Read) -> io::Result<([u8; 4], usize)> {
    let mut magic = [0_u8; 4];
    let mut filled = 0;
    while filled < magic.len() {
        match reader.read(&mut magic[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok((magic, filled))
}

fn path_compression(path: &Path) -> io::Result<Compression> {
    let mut file = File::open(path)?;
    // Non-regular files (FIFOs, named pipes, process substitutions) cannot be rewound and
    // peeking bytes here would consume data or block writers before `open_path` reads them.
    if !file.metadata()?.is_file() {
        return Ok(extension_compression(path));
    }
    let (magic, bytes_read) = read_magic_prefix(&mut file)?;
    Ok(detect_compression(path, &magic[..bytes_read]))
}

pub(crate) fn path_is_compressed(path: &Path) -> io::Result<bool> {
    Ok(path_compression(path)? != Compression::None)
}

pub(crate) fn open_path(path: &Path) -> ReaderResult<Box<dyn Read>> {
    let io_err = |err: io::Error| ReaderError::IoPath(path.to_path_buf(), err);
    let mut file = File::open(path).map_err(io_err)?;
    let is_regular = file.metadata().map_err(io_err)?.is_file();
    let (magic, bytes_read) = read_magic_prefix(&mut file).map_err(io_err)?;
    let compression = detect_compression(path, &magic[..bytes_read]);
    if is_regular {
        file.seek(SeekFrom::Start(0)).map_err(io_err)?;
        match compression {
            Compression::Gzip => Ok(Box::new(MultiGzDecoder::new(file))),
            Compression::Zstd => Ok(Box::new(zstd::stream::read::Decoder::new(file).map_err(io_err)?)),
            Compression::None => Ok(Box::new(file)),
        }
    } else {
        let chained = io::Cursor::new(magic[..bytes_read].to_vec()).chain(file);
        match compression {
            Compression::Gzip => Ok(Box::new(MultiGzDecoder::new(chained))),
            Compression::Zstd => Ok(Box::new(zstd::stream::read::Decoder::new(chained).map_err(io_err)?)),
            Compression::None => Ok(Box::new(chained)),
        }
    }
}

/// Open an arbitrary non-seekable reader and auto-detect gzip or zstd streams by magic bytes.
fn open_reader_auto_decompress<R: Read + 'static>(mut rdr: R) -> ReaderResult<Box<dyn Read>> {
    let (magic, filled) = read_magic_prefix(&mut rdr).map_err(ReaderError::Io)?;
    let prefix = &magic[..filled];
    let chained = io::Cursor::new(prefix.to_vec()).chain(rdr);
    if is_zstd_magic(prefix) {
        Ok(Box::new(zstd::stream::read::Decoder::new(chained)?))
    } else if prefix.len() >= GZIP_MAGIC.len() && prefix[..GZIP_MAGIC.len()] == GZIP_MAGIC {
        Ok(Box::new(MultiGzDecoder::new(chained)))
    } else {
        Ok(Box::new(chained))
    }
}

/// Sequential `Read` cursor backed by an explicit byte offset into a shared [`File`], avoiding
/// shared OS file-descriptor offsets when multiple readers or threads scan the same spool file.
struct PositionalFileReader {
    file: std::sync::Arc<File>,
    pos: u64,
}

impl Read for PositionalFileReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        #[cfg(unix)]
        let n = std::os::unix::fs::FileExt::read_at(&*self.file, buf, self.pos)?;
        #[cfg(windows)]
        let n = std::os::windows::fs::FileExt::seek_read(&*self.file, buf, self.pos)?;
        #[cfg(not(any(unix, windows)))]
        let n = {
            static FALLBACK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
            let _guard = FALLBACK_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let mut f = &*self.file;
            f.seek(SeekFrom::Start(self.pos))?;
            f.read(buf)?
        };
        self.pos += n as u64;
        Ok(n)
    }
}

/// Open standard input with transparent gzip and zstd magic-byte auto-decompression.
pub(crate) fn open_stdin() -> ReaderResult<Box<dyn Read>> {
    open_reader_auto_decompress(io::stdin()).map_err(|err| err.with_context(Some("stdin"), None))
}

/// Open an anonymous spooled `stdin` handle at byte 0 with an independent cursor and automatic
/// gzip/zstd decompression.
pub(crate) fn open_spooled_stdin(spool: &crate::common::types::StdinSpool) -> ReaderResult<Box<dyn Read>> {
    let reader = PositionalFileReader {
        file: std::sync::Arc::clone(spool.file()),
        pos: 0,
    };
    open_reader_auto_decompress(reader).map_err(|err| err.with_context(Some("stdin"), None))
}
