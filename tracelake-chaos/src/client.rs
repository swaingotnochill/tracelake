//! The HTTP requests the harness sends and the answers it reads.

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use std::time::Duration;
use thiserror::Error;
use tracelake_core::{Span, Trace};

use crate::check::{Fetched, SearchPage, SearchRow};
use crate::otlp::{self, Encoding, ShapeError};
use crate::spans::Namespace;

/// Longest the harness waits for the answer to any request but a
/// compaction. A request that takes longer on a live server is a hang.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Longest the harness waits for `POST /v1/compact`.
pub const COMPACT_TIMEOUT: Duration = Duration::from_secs(120);

/// The server's maximum result limit: more groups than any plan creates.
const AGGREGATE_LIMIT: u64 = tracelake_server::MAX_RESULT_LIMIT as u64;

/// HTTP method of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
    Delete,
}

/// One request, ready to send and to send again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub method: Method,
    pub path: String,
    pub content_type: Option<&'static str>,
    pub gzip: bool,
    pub body: Vec<u8>,
    pub timeout: Duration,
}

impl Request {
    fn new(method: Method, path: impl Into<String>) -> Self {
        Self {
            method,
            path: path.into(),
            content_type: None,
            gzip: false,
            body: Vec::new(),
            timeout: REQUEST_TIMEOUT,
        }
    }

    fn json(path: &str, body: &Value) -> Self {
        Self {
            content_type: Some("application/json"),
            body: body.to_string().into_bytes(),
            ..Self::new(Method::Post, path)
        }
    }

    /// `POST /v1/spans` with these spans.
    pub fn post_spans(spans: &[Span]) -> Self {
        Self::json("/v1/spans", &json!({ "spans": spans }))
    }

    /// `POST /otlp/v1/traces` exporting these spans of the OTLP family.
    pub fn export(spans: &[Span], encoding: Encoding, gzip: bool) -> Result<Self, ShapeError> {
        let request = otlp::export_request(spans)?;
        Ok(Self {
            content_type: Some(encoding.content_type()),
            gzip,
            body: otlp::encode(&request, encoding, gzip),
            ..Self::new(Method::Post, "/otlp/v1/traces")
        })
    }

    /// `POST /v1/compact`.
    pub fn compact() -> Self {
        Self {
            timeout: COMPACT_TIMEOUT,
            ..Self::new(Method::Post, "/v1/compact")
        }
    }

    /// `DELETE /v1/traces/{tenant}/{namespace}/{trace_id}`.
    pub fn delete_trace(namespace: &Namespace, trace_id: &str) -> Self {
        Self::new(Method::Delete, trace_path(namespace, trace_id))
    }

    /// `POST /v1/retention` deleting traces whose latest span starts before
    /// `before`, given to the nanosecond.
    pub fn retention(namespace: &Namespace, before: DateTime<Utc>) -> Self {
        Self::json(
            "/v1/retention",
            &json!({
                "tenant_id": namespace.tenant_id,
                "namespace": namespace.namespace,
                "before": before.to_rfc3339_opts(SecondsFormat::Nanos, true),
            }),
        )
    }

    /// `GET /v1/traces/{tenant}/{namespace}/{trace_id}`.
    pub fn fetch(namespace: &Namespace, trace_id: &str) -> Self {
        Self::new(Method::Get, trace_path(namespace, trace_id))
    }

    /// One page of `POST /v1/traces/search` over the whole namespace.
    pub fn search(namespace: &Namespace, limit: usize, cursor: Option<&str>) -> Self {
        Self::json(
            "/v1/traces/search",
            &json!({
                "tenant_id": namespace.tenant_id,
                "namespace": namespace.namespace,
                "limit": limit,
                "cursor": cursor,
            }),
        )
    }

    /// `POST /v1/spans/aggregate` counting spans, grouped by the fields of
    /// `group_by`; with none the answer is one row for the whole namespace.
    pub fn aggregate(namespace: &Namespace, group_by: &[&str]) -> Self {
        Self::json(
            "/v1/spans/aggregate",
            &json!({
                "tenant_id": namespace.tenant_id,
                "namespace": namespace.namespace,
                "group_by": group_by,
                "metrics": ["count"],
                "limit": AGGREGATE_LIMIT,
            }),
        )
    }

    /// `GET /v1/namespaces`.
    pub fn namespaces() -> Self {
        Self::new(Method::Get, "/v1/namespaces")
    }

    /// A short name for logs: method and path.
    pub fn label(&self) -> String {
        let method = match self.method {
            Method::Get => "GET",
            Method::Post => "POST",
            Method::Delete => "DELETE",
        };
        format!("{method} {}", self.path)
    }
}

fn trace_path(namespace: &Namespace, trace_id: &str) -> String {
    format!("/v1/traces/{}/{trace_id}", namespace.path())
}

/// A complete HTTP answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub status: u16,
    /// The `Retry-After` header in seconds, when the answer has one.
    pub retry_after: Option<u64>,
    pub body: Vec<u8>,
}

impl Reply {
    /// The body as JSON, or why it is not JSON.
    pub fn json(&self) -> Result<Value, String> {
        serde_json::from_slice(&self.body)
            .map_err(|error| format!("body is not JSON ({error}): {}", self.text()))
    }

    /// The start of the body as text, for messages.
    pub fn text(&self) -> String {
        const SHOWN_BYTES: usize = 300;
        let shown = &self.body[..self.body.len().min(SHOWN_BYTES)];
        String::from_utf8_lossy(shown).into_owned()
    }

    /// Reads the answer to a trace fetch: 200 with a trace, or 404.
    pub fn fetched(&self) -> Result<Fetched, String> {
        match self.status {
            404 => Ok(Fetched::Missing),
            200 => serde_json::from_slice::<Trace>(&self.body)
                .map(Fetched::Found)
                .map_err(|error| format!("trace does not parse ({error}): {}", self.text())),
            status => Err(format!("status {status}: {}", self.text())),
        }
    }

    /// Reads one search page and the cursor of the next.
    pub fn search_page(&self) -> Result<(SearchPage, Option<String>), String> {
        let body = self.json()?;
        let listed = body
            .get("traces")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("search answer has no traces: {}", self.text()))?;
        let mut rows = Vec::with_capacity(listed.len());
        for row in listed {
            let (Some(trace_id), Some(span_count), Some(status)) = (
                row.get("trace_id").and_then(Value::as_str),
                row.get("span_count").and_then(Value::as_u64),
                row.get("status").and_then(Value::as_str),
            ) else {
                return Err(format!(
                    "search row lacks trace_id, span_count, or status: {row}"
                ));
            };
            rows.push(SearchRow {
                trace_id: trace_id.to_string(),
                span_count,
                status: status.to_string(),
            });
        }
        let total = body
            .get("total")
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("search answer has no total: {}", self.text()))?;
        let next = body
            .get("next_cursor")
            .and_then(Value::as_str)
            .map(str::to_string);
        Ok((SearchPage { rows, total }, next))
    }

    /// Reads the rows of an aggregation.
    pub fn aggregate_rows(&self) -> Result<Vec<Value>, String> {
        self.json()?
            .get("rows")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| format!("aggregate answer has no rows: {}", self.text()))
    }

    /// Reads `span_count` of one namespace from `GET /v1/namespaces`;
    /// `None` when the namespace is not listed.
    pub fn namespace_span_count(&self, namespace: &Namespace) -> Result<Option<u64>, String> {
        let body = self.json()?;
        let listed = body
            .get("namespaces")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("namespace listing has no namespaces: {}", self.text()))?;
        Ok(listed
            .iter()
            .find(|entry| {
                entry.get("tenant_id").and_then(Value::as_str) == Some(&namespace.tenant_id)
                    && entry.get("namespace").and_then(Value::as_str) == Some(&namespace.namespace)
            })
            .and_then(|entry| entry.get("span_count"))
            .and_then(Value::as_u64))
    }
}

/// A request that got no complete answer.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SendError {
    /// No answer within the request's timeout.
    #[error("no answer within {seconds} s: {detail}")]
    Timeout { seconds: u64, detail: String },
    /// The connection failed: refused, reset, or closed before the answer
    /// was complete. This is what a request sees when the server dies.
    #[error("connection failed: {0}")]
    Connection(String),
}

/// Sends requests to one server process.
#[derive(Debug, Clone)]
pub struct Client {
    http: reqwest::Client,
    base: String,
}

impl Client {
    /// A client for the server on `127.0.0.1:port`. Each server process
    /// gets its own client, so no connection to a dead process is reused.
    pub fn new(port: u16) -> Self {
        Self {
            http: reqwest::Client::new(),
            base: format!("http://127.0.0.1:{port}"),
        }
    }

    /// Sends one request and reads the whole answer.
    pub async fn send(&self, request: &Request) -> Result<Reply, SendError> {
        let url = format!("{}{}", self.base, request.path);
        let mut builder = match request.method {
            Method::Get => self.http.get(url),
            Method::Post => self.http.post(url),
            Method::Delete => self.http.delete(url),
        }
        .timeout(request.timeout);
        if let Some(content_type) = request.content_type {
            builder = builder.header("content-type", content_type);
        }
        if request.gzip {
            builder = builder.header("content-encoding", "gzip");
        }
        if request.method == Method::Post {
            builder = builder.body(request.body.clone());
        }
        let fail = |error: reqwest::Error| {
            if error.is_timeout() {
                SendError::Timeout {
                    seconds: request.timeout.as_secs(),
                    detail: error_chain(&error),
                }
            } else {
                SendError::Connection(error_chain(&error))
            }
        };
        let response = builder.send().await.map_err(fail)?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse().ok());
        let body = response.bytes().await.map_err(fail)?.to_vec();
        Ok(Reply {
            status,
            retry_after,
            body,
        })
    }
}

impl Client {
    /// Sends a request until it is answered with something other than 503,
    /// for at most `patience`. The documented 503s are temporary: the hot
    /// store is still loading after a start, or a killed server's manifest
    /// lease has not run out.
    pub async fn send_patiently(
        &self,
        request: &Request,
        patience: Duration,
    ) -> Result<Reply, String> {
        const POLL: Duration = Duration::from_millis(50);
        let deadline = std::time::Instant::now() + patience;
        loop {
            match self.send(request).await {
                Ok(reply) if reply.status != 503 => return Ok(reply),
                Ok(reply) if std::time::Instant::now() > deadline => {
                    return Err(format!(
                        "{} is still answered 503 after {} ms: {}",
                        request.label(),
                        patience.as_millis(),
                        reply.text()
                    ));
                }
                Ok(_) => tokio::time::sleep(POLL).await,
                Err(error) => return Err(format!("{}: {error}", request.label())),
            }
        }
    }

    /// Waits until a freshly started server answers a trace fetch, which
    /// needs its hot store loaded, for at most `patience`.
    pub async fn wait_ready(
        &self,
        namespace: &Namespace,
        patience: Duration,
    ) -> Result<(), String> {
        const POLL: Duration = Duration::from_millis(20);
        let probe = Request::fetch(namespace, "chaos-ready-probe");
        let deadline = std::time::Instant::now() + patience;
        loop {
            if let Ok(reply) = self.send(&probe).await
                && matches!(reply.status, 200 | 404)
            {
                return Ok(());
            }
            if std::time::Instant::now() > deadline {
                return Err(format!(
                    "the server did not answer within {} s of its start",
                    patience.as_secs()
                ));
            }
            tokio::time::sleep(POLL).await;
        }
    }
}

/// An error with its causes, which is where reqwest keeps the reason.
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn namespace() -> Namespace {
        Namespace {
            tenant_id: "chaos".to_string(),
            namespace: "alpha".to_string(),
        }
    }

    fn reply(status: u16, body: &str) -> Reply {
        Reply {
            status,
            retry_after: None,
            body: body.as_bytes().to_vec(),
        }
    }

    #[test]
    fn requests_carry_the_documented_paths_and_bodies() {
        let namespace = namespace();
        assert_eq!(
            Request::fetch(&namespace, "t1").path,
            "/v1/traces/chaos/alpha/t1"
        );
        assert_eq!(
            Request::delete_trace(&namespace, "t1").label(),
            "DELETE /v1/traces/chaos/alpha/t1"
        );
        assert_eq!(Request::compact().timeout, COMPACT_TIMEOUT);

        let before = DateTime::from_timestamp_nanos(1_767_225_600_000_000_001);
        let body: Value =
            serde_json::from_slice(&Request::retention(&namespace, before).body).expect("JSON");
        assert_eq!(body["before"], json!("2026-01-01T00:00:00.000000001Z"));

        let body: Value =
            serde_json::from_slice(&Request::search(&namespace, 7, Some("c")).body).expect("JSON");
        assert_eq!(
            body,
            json!({"tenant_id": "chaos", "namespace": "alpha", "limit": 7, "cursor": "c"})
        );

        let body: Value = serde_json::from_slice(&Request::aggregate(&namespace, &["status"]).body)
            .expect("JSON");
        assert_eq!(body["group_by"], json!(["status"]));
        let body: Value =
            serde_json::from_slice(&Request::aggregate(&namespace, &[]).body).expect("JSON");
        assert_eq!(body["group_by"], json!([]));
    }

    #[test]
    fn a_fetch_answer_is_a_trace_or_a_404() {
        assert_eq!(
            reply(404, r#"{"error":"x"}"#).fetched(),
            Ok(Fetched::Missing)
        );
        let found = reply(
            200,
            r#"{"tenant_id":"chaos","namespace":"alpha","trace_id":"t1","spans":[]}"#,
        )
        .fetched()
        .expect("trace");
        assert!(matches!(found, Fetched::Found(trace) if trace.trace_id == "t1"));
        assert!(reply(500, "boom").fetched().is_err());
        assert!(reply(200, "not a trace").fetched().is_err());
    }

    #[test]
    fn a_search_page_gives_rows_total_and_cursor() {
        let (page, next) = reply(
            200,
            r#"{"traces":[{"trace_id":"t1","span_count":3,"status":"error"}],"next_cursor":"abc","total":9}"#,
        )
        .search_page()
        .expect("page");
        assert_eq!(page.total, 9);
        assert_eq!(page.rows[0].span_count, 3);
        assert_eq!(next.as_deref(), Some("abc"));

        let (_, next) = reply(200, r#"{"traces":[],"next_cursor":null,"total":0}"#)
            .search_page()
            .expect("page");
        assert_eq!(next, None);
        assert!(
            reply(200, r#"{"traces":[{"trace_id":"t1"}],"total":1}"#)
                .search_page()
                .is_err()
        );
    }

    #[test]
    fn the_namespace_listing_gives_one_namespaces_count() {
        let listing = reply(
            200,
            r#"{"namespaces":[{"tenant_id":"chaos","namespace":"beta","span_count":4},{"tenant_id":"chaos","namespace":"alpha","span_count":12}]}"#,
        );
        assert_eq!(listing.namespace_span_count(&namespace()), Ok(Some(12)));
        let other = Namespace {
            tenant_id: "chaos".to_string(),
            namespace: "gamma".to_string(),
        };
        assert_eq!(listing.namespace_span_count(&other), Ok(None));
    }
}
