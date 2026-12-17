//! Request bodies: the content type, gzip, and the protobuf and OTLP/JSON
//! encodings of `ExportTraceServiceRequest`.

use axum::http::HeaderMap;
use axum::http::header::{CONTENT_ENCODING, CONTENT_TYPE};
use flate2::read::MultiGzDecoder;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;
use std::borrow::Cow;
use std::io::Read;

use super::json::decode_json;
use super::mapping::Rejection;

/// How a request body, and so its response, is encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    /// `application/x-protobuf`
    Protobuf,
    /// `application/json`: OTLP/JSON, with hex ids and integer enums.
    Json,
}

impl Encoding {
    /// The Content-Type of a response in this encoding.
    pub fn content_type(self) -> &'static str {
        match self {
            Encoding::Protobuf => "application/x-protobuf",
            Encoding::Json => "application/json",
        }
    }
}

/// Why a body could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    /// A Content-Type or Content-Encoding this endpoint does not take.
    Unsupported(String),
    /// Larger than the limit once decompressed.
    TooLarge { limit: usize },
    /// Not a valid gzip stream or not a valid request.
    Malformed(String),
}

/// The encoding named by the Content-Type header; parameters such as
/// `charset` are ignored.
pub fn request_encoding(headers: &HeaderMap) -> Result<Encoding, DecodeError> {
    let content_type = header_value(headers, CONTENT_TYPE);
    match content_type.as_deref() {
        Some("application/x-protobuf" | "application/protobuf") => Ok(Encoding::Protobuf),
        Some("application/json") => Ok(Encoding::Json),
        other => Err(DecodeError::Unsupported(format!(
            "Content-Type must be application/x-protobuf or application/json, got {}",
            other.unwrap_or("none")
        ))),
    }
}

/// A header's value without parameters, trimmed and lower-cased.
fn header_value(headers: &HeaderMap, name: axum::http::HeaderName) -> Option<String> {
    let value = headers.get(name)?.to_str().ok()?;
    let bare = value.split(';').next().unwrap_or_default();
    Some(bare.trim().to_ascii_lowercase())
}

/// The body after its Content-Encoding: as sent, or gunzipped with a cap of
/// `limit` bytes, so a small gzip bomb cannot exhaust memory.
pub fn decompressed<'a>(
    headers: &HeaderMap,
    body: &'a [u8],
    limit: usize,
) -> Result<Cow<'a, [u8]>, DecodeError> {
    match header_value(headers, CONTENT_ENCODING).as_deref() {
        None | Some("" | "identity") => Ok(Cow::Borrowed(body)),
        Some("gzip") => gunzip(body, limit).map(Cow::Owned),
        Some(other) => Err(DecodeError::Unsupported(format!(
            "Content-Encoding must be gzip or none, got {other}"
        ))),
    }
}

fn gunzip(body: &[u8], limit: usize) -> Result<Vec<u8>, DecodeError> {
    // Reserved at once rather than grown by doubling, which could leave up
    // to twice the limit allocated. Pages are only taken as they are written.
    let mut bytes = Vec::with_capacity(limit + 1);
    MultiGzDecoder::new(body)
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| DecodeError::Malformed(format!("body is not valid gzip: {error}")))?;
    if bytes.len() > limit {
        return Err(DecodeError::TooLarge { limit });
    }
    Ok(bytes)
}

/// A decoded request, and the spans the decoding already rejected (an
/// OTLP/JSON span whose id is not hex).
#[derive(Debug)]
pub struct Decoded {
    pub request: ExportTraceServiceRequest,
    pub rejected: Vec<Rejection>,
}

/// Decodes an `ExportTraceServiceRequest`.
pub fn decode_request(encoding: Encoding, bytes: &[u8]) -> Result<Decoded, DecodeError> {
    match encoding {
        Encoding::Protobuf => ExportTraceServiceRequest::decode(bytes)
            .map(|request| Decoded {
                request,
                rejected: Vec::new(),
            })
            .map_err(|error| {
                DecodeError::Malformed(format!(
                    "body is not a protobuf ExportTraceServiceRequest: {error}"
                ))
            }),
        Encoding::Json => decode_json(bytes)
            .map(|json| Decoded {
                request: json.request,
                rejected: json.rejected,
            })
            .map_err(|error| {
                DecodeError::Malformed(format!(
                    "body is not an OTLP/JSON ExportTraceServiceRequest: {error}"
                ))
            }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    fn headers(content_type: &str, encoding: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_str(content_type).expect("header"),
        );
        if let Some(encoding) = encoding {
            headers.insert(
                CONTENT_ENCODING,
                HeaderValue::from_str(encoding).expect("header"),
            );
        }
        headers
    }

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(bytes).expect("compresses");
        encoder.finish().expect("finishes")
    }

    #[test]
    fn the_content_type_picks_the_encoding() {
        let json = headers("application/json; charset=utf-8", None);
        assert_eq!(request_encoding(&json), Ok(Encoding::Json));
        let protobuf = headers("Application/X-Protobuf", None);
        assert_eq!(request_encoding(&protobuf), Ok(Encoding::Protobuf));
        assert!(matches!(
            request_encoding(&headers("text/plain", None)),
            Err(DecodeError::Unsupported(_))
        ));
        assert!(matches!(
            request_encoding(&HeaderMap::new()),
            Err(DecodeError::Unsupported(_))
        ));
    }

    #[test]
    fn gzip_bodies_are_decompressed_and_plain_ones_kept() {
        let body = b"hello otlp".to_vec();
        let zipped = gzip(&body);
        let gz = headers("application/json", Some("gzip"));
        assert_eq!(
            decompressed(&gz, &zipped, 100).expect("gunzips").as_ref(),
            &body[..]
        );
        let plain = headers("application/json", None);
        assert_eq!(
            decompressed(&plain, &body, 100).expect("kept").as_ref(),
            &body[..]
        );
        let other = headers("application/json", Some("br"));
        assert!(matches!(
            decompressed(&other, &body, 100),
            Err(DecodeError::Unsupported(_))
        ));
    }

    #[test]
    fn a_gzip_bomb_stops_at_the_limit() {
        let zipped = gzip(&vec![0u8; 10 * 1024 * 1024]);
        assert!(zipped.len() < 64 * 1024, "ten MiB of zeros compress well");
        let gz = headers("application/json", Some("gzip"));
        assert_eq!(
            decompressed(&gz, &zipped, 1024 * 1024),
            Err(DecodeError::TooLarge { limit: 1024 * 1024 })
        );
    }

    #[test]
    fn broken_gzip_and_bodies_are_malformed() {
        let gz = headers("application/json", Some("gzip"));
        assert!(matches!(
            decompressed(&gz, b"not gzip", 100),
            Err(DecodeError::Malformed(_))
        ));
        assert!(matches!(
            decode_request(Encoding::Json, b"{"),
            Err(DecodeError::Malformed(_))
        ));
        assert!(matches!(
            decode_request(Encoding::Protobuf, &[0xff, 0xff, 0xff]),
            Err(DecodeError::Malformed(_))
        ));
    }

    #[test]
    fn otlp_json_reads_hex_ids_string_times_and_integer_enums() {
        let body = br#"{"resourceSpans":[{"resource":{"attributes":[
            {"key":"service.name","value":{"stringValue":"bot"}}]},
          "scopeSpans":[{"scope":{"name":"s"},"spans":[{
            "traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174",
            "parentSpanId":"","name":"chat","kind":3,
            "startTimeUnixNano":"1544712660000000000","endTimeUnixNano":1544712661000000000,
            "attributes":[{"key":"n","value":{"intValue":"42"}},
                          {"key":"a","value":{"arrayValue":{"values":[{"boolValue":true}]}}}],
            "status":{"code":2,"message":"boom"}}]}]}]}"#;
        let request = decode_request(Encoding::Json, body)
            .expect("decodes")
            .request;
        let span = &request.resource_spans[0].scope_spans[0].spans[0];
        assert_eq!(span.trace_id.len(), 16);
        assert_eq!(
            span.span_id,
            vec![0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74]
        );
        assert!(span.parent_span_id.is_empty());
        assert_eq!(span.kind, 3);
        assert_eq!(span.start_time_unix_nano, 1_544_712_660_000_000_000);
        assert_eq!(span.end_time_unix_nano, 1_544_712_661_000_000_000);
        assert_eq!(span.status.as_ref().map(|status| status.code), Some(2));
        assert_eq!(span.attributes.len(), 2);
    }
}
