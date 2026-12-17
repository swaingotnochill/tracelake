//! Query engine: fetches traces by merging the hot SlateDB store with
//! compacted segments, and queries user-defined tables.

pub mod aggregate;
pub mod merge;
pub mod path_filter;
pub mod path_index;
pub mod record_query;
pub mod search;
pub mod trace_fetch;
pub mod trace_search;

pub use aggregate::{AggregateMetric, AggregateRequest, AggregateResult, DEFAULT_AGGREGATE_LIMIT};
pub use merge::merge_spans;
pub use path_filter::{
    FilterScope, PathFilter, PathOperator, PathPredicate, project_trace_paths,
    project_trace_paths_with_schema, validate_projection,
};
pub use path_index::{PathLookup, PathSlice};
pub use record_query::{DEFAULT_RECORD_LIMIT, RecordFilter, RecordQuery, RecordQueryResult};
pub use search::{DEFAULT_SEARCH_LIMIT, TraceSearch, TraceSummary};
pub use trace_fetch::{QueryError, TraceLakeReader};
