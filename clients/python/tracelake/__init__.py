"""Dependency-free Python client for the TraceLake HTTP API."""

from __future__ import annotations

import json
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import (
    HTTPRedirectHandler,
    Request,
    build_opener,
)

__all__ = ["TraceLakeClient", "TraceLakeError", "__version__"]
__version__ = "0.1.0"

MAX_RESULT_LIMIT = 1000


class TraceLakeError(Exception):
    """An HTTP or transport failure from TraceLake.

    HTTP failures retain the decoded body and response headers. Transport
    failures have no status, body, or headers.
    """

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.body = body
        self.headers = headers


class _AuthStrippingRedirectHandler(HTTPRedirectHandler):
    """Follow redirects without forwarding credentials to another origin."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is not None and _origin(req.full_url) != _origin(newurl):
            for header_values in (redirected.headers, redirected.unredirected_hdrs):
                for name in list(header_values):
                    if name.lower() in ("authorization", "proxy-authorization"):
                        del header_values[name]
        return redirected


def _origin(url: str) -> tuple[str, str | None, int | None]:
    parts = urlsplit(url)
    default_port = {"http": 80, "https": 443}.get(parts.scheme.lower())
    return (parts.scheme.lower(), parts.hostname, parts.port or default_port)


def _segment(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("path identifier must be a non-empty string")
    return quote(value, safe="")


class TraceLakeClient:
    """Client for one TraceLake server or endpoint."""

    def __init__(
        self,
        base_url: str,
        api_token: str | None = None,
        timeout: float = 30.0,
    ) -> None:
        if not base_url:
            raise ValueError("base_url must not be empty")
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self.base_url = base_url.rstrip("/")
        self.api_token = api_token
        self.timeout = float(timeout)
        self._opener = build_opener(_AuthStrippingRedirectHandler())

    def _headers(self, has_body: bool) -> dict[str, str]:
        headers = {"accept": "application/json"}
        if has_body:
            headers["content-type"] = "application/json"
        if self.api_token:
            headers["authorization"] = f"Bearer {self.api_token}"
        return headers

    def _request(
        self,
        method: str,
        path: str,
        body: Any | None = None,
        query: dict[str, str] | None = None,
        *,
        raw: bool = False,
    ) -> Any:
        url = self.base_url + path
        if query:
            url = f"{url}?{urlencode(query)}"
        data = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        request = Request(
            url,
            data=data,
            method=method,
            headers=self._headers(data is not None),
        )
        try:
            with self._opener.open(request, timeout=self.timeout) as response:
                payload = response.read()
        except HTTPError as error:
            raise self._http_error(error) from error
        except (URLError, OSError) as error:
            raise TraceLakeError(f"TraceLake request failed: {error}") from error

        if raw:
            return payload.decode("utf-8", errors="replace")
        decoded = self._decode(payload)
        if decoded is _INVALID_JSON:
            raise TraceLakeError("TraceLake returned a non-JSON response")
        return decoded

    @staticmethod
    def _decode(payload: bytes) -> Any:
        if not payload:
            return None
        try:
            return json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return _INVALID_JSON

    def health(self) -> dict[str, Any]:
        return self._request("GET", "/health")

    def liveness(self) -> dict[str, Any]:
        return self._request("GET", "/health/live")

    def metrics(self) -> str:
        return self._request("GET", "/metrics", raw=True)

    def ingest_spans(self, spans: list[dict[str, Any]]) -> dict[str, Any]:
        return self._request("POST", "/v1/spans", {"spans": spans})

    def ingest_otlp(self, payload: bytes, *, content_type: str) -> bytes:
        url = self.base_url + "/otlp/v1/traces"
        headers = {
            "accept": "application/json",
            "content-type": content_type,
        }
        if self.api_token:
            headers["authorization"] = f"Bearer {self.api_token}"
        request = Request(url, data=payload, method="POST", headers=headers)
        try:
            with self._opener.open(request, timeout=self.timeout) as response:
                return response.read()
        except HTTPError as error:
            raise self._http_error(error) from error
        except (URLError, OSError) as error:
            raise TraceLakeError(f"TraceLake request failed: {error}") from error

    def _http_error(self, error: HTTPError) -> TraceLakeError:
        parsed = self._decode(error.read())
        message = (
            parsed.get("error") if isinstance(parsed, dict) else None
        ) or f"HTTP {error.code} from TraceLake"
        headers = dict(error.headers.items()) if error.headers is not None else None
        return TraceLakeError(
            str(message), status=error.code, body=parsed, headers=headers
        )

    def whoami(self) -> dict[str, Any]:
        return self._request("GET", "/v1/whoami")

    def get_trace(self, tenant_id: str, namespace: str, trace_id: str) -> dict[str, Any]:
        return self._request(
            "GET",
            f"/v1/traces/{_segment(tenant_id)}/{_segment(namespace)}/{_segment(trace_id)}",
        )

    def delete_trace(self, tenant_id: str, namespace: str, trace_id: str) -> dict[str, Any]:
        return self._request(
            "DELETE",
            f"/v1/traces/{_segment(tenant_id)}/{_segment(namespace)}/{_segment(trace_id)}",
        )

    def get_span_payload(
        self,
        tenant_id: str,
        namespace: str,
        trace_id: str,
        span_id: str,
    ) -> dict[str, Any]:
        return self._request(
            "GET",
            (
                f"/v1/traces/{_segment(tenant_id)}/{_segment(namespace)}"
                f"/{_segment(trace_id)}/spans/{_segment(span_id)}/payload"
            ),
        )

    def search(self, tenant_id: str, namespace: str, **filters: Any) -> dict[str, Any]:
        body = {"tenant_id": tenant_id, "namespace": namespace, **filters}
        return self._request("POST", "/v1/traces/search", body)

    def search_all(
        self,
        tenant_id: str,
        namespace: str,
        *,
        max_pages: int = 100,
        **filters: Any,
    ) -> list[dict[str, Any]]:
        if max_pages <= 0:
            raise ValueError("max_pages must be positive")
        traces: list[dict[str, Any]] = []
        cursor: str | None = filters.pop("cursor", None)
        for _ in range(max_pages):
            body_filters = dict(filters)
            if cursor is not None:
                body_filters["cursor"] = cursor
            page = self.search(tenant_id, namespace, **body_filters)
            traces.extend(page.get("traces", []))
            cursor = page.get("next_cursor")
            if not cursor:
                return traces
        raise TraceLakeError(f"search exceeded {max_pages} pages")

    def aggregate_spans(
        self,
        tenant_id: str,
        namespace: str,
        *,
        group_by: list[str] | None = None,
        metrics: list[Any] | None = None,
        filter: dict[str, Any] | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        if limit > MAX_RESULT_LIMIT:
            raise ValueError(f"limit must be at most {MAX_RESULT_LIMIT}")
        body: dict[str, Any] = {
            "tenant_id": tenant_id,
            "namespace": namespace,
            "group_by": group_by or [],
            "metrics": metrics or ["count"],
            "limit": limit,
        }
        if filter is not None:
            body["filter"] = filter
        return self._request("POST", "/v1/spans/aggregate", body)

    def get_path_schema(self, tenant_id: str, namespace: str) -> dict[str, Any]:
        return self._request(
            "GET",
            f"/v1/namespaces/{_segment(tenant_id)}/{_segment(namespace)}/schema",
        )

    def put_path_schema(
        self,
        tenant_id: str,
        namespace: str,
        paths: dict[str, dict[str, Any]],
    ) -> dict[str, Any]:
        return self._request(
            "PUT",
            f"/v1/namespaces/{_segment(tenant_id)}/{_segment(namespace)}/schema",
            {"paths": paths},
        )

    def list_tables(self, tenant_id: str, namespace: str) -> dict[str, Any]:
        return self._request(
            "GET",
            f"/v1/tables/{_segment(tenant_id)}/{_segment(namespace)}",
        )

    def put_table_schema(
        self,
        tenant_id: str,
        namespace: str,
        table: str,
        schema: dict[str, Any],
    ) -> dict[str, Any]:
        return self._request(
            "PUT",
            f"/v1/tables/{_segment(tenant_id)}/{_segment(namespace)}/{_segment(table)}/schema",
            schema,
        )

    def get_table_schema(self, tenant_id: str, namespace: str, table: str) -> dict[str, Any]:
        return self._request(
            "GET",
            f"/v1/tables/{_segment(tenant_id)}/{_segment(namespace)}/{_segment(table)}/schema",
        )

    def put_records(
        self,
        tenant_id: str,
        namespace: str,
        table: str,
        records: list[dict[str, Any]],
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/tables/{_segment(tenant_id)}/{_segment(namespace)}/{_segment(table)}/records",
            {"records": records},
        )

    def get_record(
        self,
        tenant_id: str,
        namespace: str,
        table: str,
        record_id: str,
    ) -> dict[str, Any]:
        return self._request(
            "GET",
            (
                f"/v1/tables/{_segment(tenant_id)}/{_segment(namespace)}"
                f"/{_segment(table)}/records/{_segment(record_id)}"
            ),
        )

    def delete_record(
        self,
        tenant_id: str,
        namespace: str,
        table: str,
        record_id: str,
    ) -> dict[str, Any]:
        return self._request(
            "DELETE",
            (
                f"/v1/tables/{_segment(tenant_id)}/{_segment(namespace)}"
                f"/{_segment(table)}/records/{_segment(record_id)}"
            ),
        )

    def query_records(
        self,
        tenant_id: str,
        namespace: str,
        table: str,
        *,
        filter: dict[str, Any] | None = None,
        projection: list[str] | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        if limit > MAX_RESULT_LIMIT:
            raise ValueError(f"limit must be at most {MAX_RESULT_LIMIT}")
        body: dict[str, Any] = {"limit": limit}
        if filter is not None:
            body["filter"] = filter
        if projection is not None:
            body["projection"] = projection
        return self._request(
            "POST",
            f"/v1/tables/{_segment(tenant_id)}/{_segment(namespace)}/{_segment(table)}/query",
            body,
        )

    def aggregate_records(
        self,
        tenant_id: str,
        namespace: str,
        table: str,
        *,
        group_by: list[str] | None = None,
        metrics: list[Any] | None = None,
        limit: int = 100,
    ) -> dict[str, Any]:
        if limit > MAX_RESULT_LIMIT:
            raise ValueError(f"limit must be at most {MAX_RESULT_LIMIT}")
        body = {
            "group_by": group_by or [],
            "metrics": metrics or ["count"],
            "limit": limit,
        }
        return self._request(
            "POST",
            f"/v1/tables/{_segment(tenant_id)}/{_segment(namespace)}/{_segment(table)}/aggregate",
            body,
        )

    def ingest_eval(
        self,
        tenant_id: str,
        namespace: str,
        log: dict[str, Any],
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/evals",
            {"tenant_id": tenant_id, "namespace": namespace, "log": log},
        )

    def retention(
        self,
        tenant_id: str,
        namespace: str,
        before: str,
    ) -> dict[str, Any]:
        return self._request(
            "POST",
            "/v1/retention",
            {"tenant_id": tenant_id, "namespace": namespace, "before": before},
        )

    def compact(self) -> dict[str, Any]:
        return self._request("POST", "/v1/compact")

    def list_namespaces(self, tenant_id: str | None = None) -> dict[str, Any]:
        query = {"tenant_id": tenant_id} if tenant_id is not None else None
        return self._request("GET", "/v1/namespaces", query=query)


_INVALID_JSON = object()
