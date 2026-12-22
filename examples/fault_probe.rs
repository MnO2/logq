//! Runs a query several times in this process, with events that fail on purpose, for
//! `scripts/fault_boundary_fuzz.py`.
//!
//!   fault_probe < case.json
//!
//! Prints one line of JSON for each run, as soon as the run is over, and one for the process. The case
//! names files and events, never code. See `src/app/fault_probe.rs` for its fields.
use std::io::Read;

fn main() {
    let mut case = String::new();
    let result = std::io::stdin()
        .read_to_string(&mut case)
        .map_err(logq::app::AppError::WriteIo)
        .and_then(|_| logq::app::fault_probe::run_case(&case, &mut std::io::stdout().lock()));
    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(2);
    }
}
