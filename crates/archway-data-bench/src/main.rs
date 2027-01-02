//! `cargo run --release -p archway-data-bench -- [--json | --markdown] [--quick]`
//! Use `--soak` with a sibling archway-data executable or `--binary PATH`.
//!
//! Exit status: 0 when every timing ran and every value-level parity check passed; 3 when
//! the report was emitted but a parity check failed; 1 when the benchmark could not run or exceeded a soak budget.
#![forbid(unsafe_code)]

use archway_data_bench::{Faults, cli_main};

fn main() {
    let code = cli_main(
        std::env::args().skip(1),
        &Faults::default(),
        &mut std::io::stdout().lock(),
        &mut std::io::stderr().lock(),
    );
    std::process::exit(code);
}
