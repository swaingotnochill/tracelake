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
            eprintln!("tracelake: {message}");
            std::process::exit(tracelake_server::cli::USAGE_ERROR_EXIT);
        }
    }
    tracelake_server::serve::serve_from_env().await;
}
