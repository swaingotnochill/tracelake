//! TraceLake HTTP server entry point.

/// The server's allocator. With glibc's malloc, memory freed after a
/// compaction pass stayed with the process: six passes of about 100,000 spans
/// left 2.8 GB resident, against 0.8 GB with mimalloc, which also compacted
/// faster (`docs/benchmarks.md`). It is built without transparent huge
/// pages (`no_thp`): with them, fresh memory cost so much system time that a
/// first search after a start took 0.26 to 1.4 s instead of 0.06 s, while
/// memory over repeated compactions stayed the same.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() {
    match tracelake_server::cli::parse_args(std::env::args().skip(1)) {
        Ok(tracelake_server::cli::CliAction::Serve) => {}
        Ok(tracelake_server::cli::CliAction::Help) => {
            print!("{}", tracelake_server::cli::usage());
            return;
        }
        Err(message) => {
            eprintln!("tracelake-server: {message}");
            std::process::exit(tracelake_server::cli::USAGE_ERROR_EXIT);
        }
    }
    tracelake_server::serve::serve_from_env().await;
}
