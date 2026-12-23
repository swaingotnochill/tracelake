//! Public OpenAPI 3.1 contract for the HTTP API.

use axum::response::IntoResponse;

/// Path of the OpenAPI document.
pub const ROUTE: &str = "/openapi.json";

/// Content type of the OpenAPI document.
pub const CONTENT_TYPE: &str = "application/json";

const DOCUMENT: &str = include_str!("../../openapi/tracelake.openapi.json");

/// Serves the checked-in OpenAPI 3.1 JSON document without requiring a token.
pub async fn get_openapi() -> impl IntoResponse {
    ([(axum::http::header::CONTENT_TYPE, CONTENT_TYPE)], DOCUMENT)
}
