//! Command-line arguments of the `tracelake-server` binary. The server is
//! configured through environment variables; the only arguments are
//! `--help` and `-h`.

/// What the binary should do for its arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliAction {
    /// No arguments: start the server.
    Serve,
    /// `--help` or `-h`: print [`usage`] and exit.
    Help,
}

/// Exit status for an argument the binary does not know.
pub const USAGE_ERROR_EXIT: i32 = 2;

/// Reads the arguments after the program name. An unknown argument is an
/// error message naming it.
pub fn parse_args<I: IntoIterator<Item = String>>(args: I) -> Result<CliAction, String> {
    let mut action = CliAction::Serve;
    for arg in args {
        match arg.as_str() {
            "--help" | "-h" => action = CliAction::Help,
            other => {
                return Err(format!(
                    "unknown argument '{other}'; the server is configured with environment variables, see --help"
                ));
            }
        }
    }
    Ok(action)
}

/// The help text: what the binary does and the environment variables it
/// reads, with their defaults.
pub fn usage() -> String {
    "\
tracelake-server: the TraceLake HTTP API

Usage: tracelake-server [--help]

Configuration is read from environment variables (defaults in brackets):
  TRACELAKE_ADDR                     address to listen on [127.0.0.1:8080]
  TRACELAKE_STORE                    local, s3, or gcs [local]
  TRACELAKE_DATA_DIR                 data directory for the local store [./tracelake-data]
  TRACELAKE_BUCKET                   bucket for s3 or gcs (required there)
  TRACELAKE_REGION                   bucket region [provider default]
  TRACELAKE_ENDPOINT                 S3-compatible endpoint URL [AWS]
  TRACELAKE_PREFIX                   object key prefix [tracelake]
  TRACELAKE_READ_ONLY                1 to serve reads only from another writer's store [0]
  TRACELAKE_QUERY_TIMEOUT_MS         read timeout per request [30000]
  TRACELAKE_TENANT_CONCURRENCY       concurrent reads per tenant [16]
  TRACELAKE_TENANT_RATE              reads per second per tenant, 0 = unlimited [0]
  TRACELAKE_API_TOKEN                admin bearer token [none: no authentication]
  TRACELAKE_TENANT_TOKENS            tenant:token[:read],... tenant tokens [none]
  TRACELAKE_OTLP_TENANT              OTLP tenant when a resource names none [none]
  TRACELAKE_OTLP_NAMESPACE           OTLP namespace when a resource names none [none]
  TRACELAKE_OTLP_SPANS_PER_SECOND    OTLP spans per second per tenant, 0 = unlimited [0]
  TRACELAKE_OTLP_BURST_SPANS         OTLP spans a tenant may send at once, 0 = one second's worth [0]
  TRACELAKE_COMPACT_INTERVAL_MS      background compaction interval, 0 = off [30000]
  TRACELAKE_COMPACT_MAX_SPANS        spans per segment [100000]
  TRACELAKE_COMPACT_MAX_SEGMENTS     segments per compaction pass [8]
  TRACELAKE_MANIFEST_LEASE_MS        local store: how long a manifest lock file stays valid without
                                     renewal; after a kill -9, compaction waits this long [30000]
  TRACELAKE_ORPHAN_GRACE_MS          local store: age at which a segment file that no manifest
                                     names is deleted, at start and after each compaction [900000]
  TRACELAKE_SEGMENT_TIER             hot, warm, or cold for new segments [hot]
  TRACELAKE_PACK_CACHE               local directory caching hot and warm pack blocks [none]
  TRACELAKE_SEARCH_TABLE_CACHE_BYTES search summary table cache [536870912]
  TRACELAKE_SEARCH_VALUES_CACHE_BYTES  decoded attribute value cache [268435456]
  TRACELAKE_UI_DIR                   directory of the built web viewer [tracelake-ui/dist]

See docs/api.md for the endpoints.
"
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<CliAction, String> {
        parse_args(args.iter().map(|arg| arg.to_string()))
    }

    #[test]
    fn no_arguments_start_the_server() {
        assert_eq!(parse(&[]), Ok(CliAction::Serve));
    }

    #[test]
    fn help_flags_ask_for_usage() {
        assert_eq!(parse(&["--help"]), Ok(CliAction::Help));
        assert_eq!(parse(&["-h"]), Ok(CliAction::Help));
    }

    #[test]
    fn unknown_arguments_are_refused() {
        let error = parse(&["--port", "9000"]).expect_err("unknown flag");
        assert!(error.contains("--port"));
    }

    #[test]
    fn usage_names_every_variable_the_server_reads() {
        let text = usage();
        for name in [
            "TRACELAKE_ADDR",
            "TRACELAKE_DATA_DIR",
            "TRACELAKE_STORE",
            "TRACELAKE_READ_ONLY",
            "TRACELAKE_MANIFEST_LEASE_MS",
            "TRACELAKE_ORPHAN_GRACE_MS",
        ] {
            assert!(text.contains(name), "{name}");
        }
    }
}
