//! `tracelake-chaos`: chaos tests for TraceLake. See `--help` and
//! `docs/chaos.md`.

use std::process::ExitCode;
use tracelake_chaos::cli::{Command, USAGE_ERROR_EXIT, parse_args, usage};
use tracelake_chaos::compactors::COMPACTOR_MODE;
use tracelake_chaos::plant::{PLANT_MODE, QUARANTINE_MODE};
use tracelake_chaos::server::SERVE_MODE;

/// The server under test is this binary in its serve mode, so the binary
/// uses the server's allocator (see `tracelake-server/src/main.rs`).
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("tracelake-chaos: the async runtime could not be started: {error}");
            return ExitCode::FAILURE;
        }
    };
    if let Some(exit) = hidden_mode(&runtime, &args) {
        return exit;
    }
    let options = match parse_args(&args) {
        Ok(Command::Help) => {
            print!("{}", usage());
            return ExitCode::SUCCESS;
        }
        Ok(Command::Run(options)) => options,
        Err(message) => {
            eprintln!("tracelake-chaos: {message}\nrun with --help for the list of options");
            return ExitCode::from(USAGE_ERROR_EXIT);
        }
    };
    let command = format!("cargo run -p tracelake-chaos -- {}", args.join(" "));
    match runtime.block_on(tracelake_chaos::runner::run(options, command)) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(message) => {
            eprintln!("tracelake-chaos: {message}");
            ExitCode::from(USAGE_ERROR_EXIT)
        }
    }
}

/// Runs one of the hidden modes when the first argument names it: the
/// harness starts itself as the server under test, as each of the two
/// compactors of the two-compactor check, and to plant unreadable spans in
/// a hot store and list its quarantine. `None` means an ordinary command.
fn hidden_mode(runtime: &tokio::runtime::Runtime, args: &[String]) -> Option<ExitCode> {
    let (mode, rest) = args.split_first()?;
    let result = match mode.as_str() {
        SERVE_MODE => {
            runtime.block_on(tracelake_chaos::server::serve());
            Ok(())
        }
        COMPACTOR_MODE => runtime.block_on(tracelake_chaos::compactors::compactor_main(rest)),
        PLANT_MODE => runtime.block_on(tracelake_chaos::plant::plant_main(rest)),
        QUARANTINE_MODE => runtime.block_on(tracelake_chaos::plant::quarantine_main(rest)),
        _ => return None,
    };
    Some(match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("tracelake-chaos {mode}: {message}");
            ExitCode::FAILURE
        }
    })
}
