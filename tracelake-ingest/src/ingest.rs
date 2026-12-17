use thiserror::Error;
use tracelake_core::{KeyError, RecordError};

#[derive(Debug, Error)]
/// Errors returned by TraceLake ingest operations.
pub enum IngestError {
    #[error("span key encoding failed: {0}")]
    Key(#[from] KeyError),

    #[error("record does not match its schema: {0}")]
    Record(#[from] RecordError),

    #[error("span serialization failed")]
    Json(#[from] serde_json::Error),

    #[error("slatedb operation failed")]
    SlateDb(#[from] slatedb::Error),

    #[error("namespace statistics failed: {0}")]
    Stats(#[from] tracelake_core::NamespaceStatsError),

    #[error("hot store is read-only in this process")]
    ReadOnly,

    #[error("hot store is still loading after a restart; retry shortly")]
    Starting,

    #[error("hot store failed to load: {0}")]
    LoadFailed(String),

    #[error(
        "compaction moved hot data into segments after they were read for retention; read them again and retry"
    )]
    SegmentsChanged,

    #[error("hot store write did not run to its end: {0}")]
    WriteAborted(String),

    #[error("span search row failed: {0}")]
    Summary(#[from] tracelake_core::TraceSummaryError),

    #[error("hot store write {seq} was applied but not made durable: the store closed ({reason})")]
    NotDurable { seq: u64, reason: String },
}
