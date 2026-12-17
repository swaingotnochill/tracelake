//! The trace search engine behind `POST /v1/traces/search`.
//!
//! A search lists whole traces with their summary values, filtered, sorted,
//! and paged by keyset. See `docs/api.md` for the request and response.

pub mod cache;
pub mod columns;
pub mod cursor;
pub mod custom;
mod engine;
mod fallback;
pub mod filter;
pub mod hot;
pub mod hot_values;
pub mod layers;
mod merged;
pub mod order;
pub mod payload;
pub mod request;
pub mod response;
mod scan;
pub mod text;
pub mod values;

pub use payload::SpanPayload;
pub use request::SearchRequest;
pub use response::SearchResponse;
pub use values::NamespaceValues;
