import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from tracelake import TraceLakeClient, TraceLakeError


class Recorder:
    def __init__(self):
        self.requests = []
        self.responses = []

    def push(self, status, body, content_type="application/json", headers=None):
        self.responses.append((status, body, content_type, headers or {}))


def make_server(recorder):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            return

        def handle_any(self):
            length = int(self.headers.get("content-length", "0"))
            raw = self.rfile.read(length) if length else b""
            recorder.requests.append(
                {
                    "method": self.command,
                    "path": self.path,
                    "headers": {k.lower(): v for k, v in self.headers.items()},
                    "body": raw,
                }
            )
            status, body, content_type, headers = (
                recorder.responses.pop(0)
                if recorder.responses
                else (200, b"{}", "application/json", {})
            )
            if isinstance(body, (dict, list)):
                body = json.dumps(body).encode()
            elif isinstance(body, str):
                body = body.encode()
            self.send_response(status)
            self.send_header("content-type", content_type)
            self.send_header("content-length", str(len(body)))
            for name, value in headers.items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(body)

        do_GET = handle_any
        do_POST = handle_any
        do_PUT = handle_any
        do_DELETE = handle_any

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


class ClientTests(unittest.TestCase):
    def setUp(self):
        self.recorder = Recorder()
        self.server, self.thread = make_server(self.recorder)
        host, port = self.server.server_address
        self.client = TraceLakeClient(f"http://{host}:{port}/", api_token="secret")

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def last(self):
        return self.recorder.requests[-1]

    def test_ingest_spans_sets_auth_json_and_body(self):
        self.recorder.push(200, {"written": 1})
        result = self.client.ingest_spans([{"trace_id": "t-1"}])
        self.assertEqual(result["written"], 1)
        req = self.last()
        self.assertEqual(req["method"], "POST")
        self.assertEqual(req["path"], "/v1/spans")
        self.assertEqual(req["headers"]["authorization"], "Bearer secret")
        self.assertEqual(req["headers"]["content-type"], "application/json")
        self.assertEqual(json.loads(req["body"]), {"spans": [{"trace_id": "t-1"}]})

    def test_path_segments_are_url_encoded(self):
        self.recorder.push(200, {"trace_id": "t/1"})
        self.client.get_trace("tenant a", "ns/1", "t/1")
        self.assertEqual(self.last()["path"], "/v1/traces/tenant%20a/ns%2F1/t%2F1")

    def test_error_status_is_mapped(self):
        self.recorder.push(
            429, {"error": "slow down"}, headers={"Retry-After": "5"}
        )
        with self.assertRaises(TraceLakeError) as caught:
            self.client.search("acme", "prod", status="error")
        self.assertEqual(caught.exception.status, 429)
        self.assertEqual(caught.exception.body, {"error": "slow down"})
        self.assertEqual(caught.exception.headers.get("Retry-After"), "5")
        self.assertIn("slow down", str(caught.exception))

    def test_whoami(self):
        self.recorder.push(200, {"auth": "admin", "tenant_id": None, "can_write": True})
        result = self.client.whoami()
        self.assertEqual(self.last()["path"], "/v1/whoami")
        self.assertEqual(result["auth"], "admin")

    def test_same_origin_redirect_preserves_authorization(self):
        self.recorder.push(307, b"", headers={"Location": "/v1/whoami"})
        self.recorder.push(200, {"auth": "admin", "tenant_id": None, "can_write": True})
        self.client.whoami()
        self.assertEqual(self.last()["headers"]["authorization"], "Bearer secret")

    def test_cross_origin_redirect_strips_authorization(self):
        target = Recorder()
        target.push(200, {"auth": "none", "tenant_id": None, "can_write": True})
        server, thread = make_server(target)
        host, port = server.server_address
        self.recorder.push(
            307, b"", headers={"Location": f"http://{host}:{port}/v1/whoami"}
        )
        try:
            self.client.whoami()
            self.assertNotIn("authorization", target.requests[-1]["headers"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_otlp_cross_origin_redirect_strips_authorization(self):
        target = Recorder()
        target.push(200, b"{}")
        server, thread = make_server(target)
        host, port = server.server_address
        self.recorder.push(
            303,
            b"",
            headers={"Location": f"http://{host}:{port}/otlp/v1/traces"},
        )
        try:
            self.client.ingest_otlp(b"payload", content_type="application/x-protobuf")
            request = target.requests[-1]
            self.assertNotIn("authorization", request["headers"])
            self.assertEqual(request["method"], "GET")
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_search_and_pagination(self):
        self.recorder.push(
            200,
            {
                "traces": [{"trace_id": "t-1"}],
                "next_cursor": "cursor-1",
                "total": 2,
            },
        )
        self.recorder.push(
            200,
            {"traces": [{"trace_id": "t-2"}], "next_cursor": None, "total": 2},
        )
        traces = self.client.search_all("acme", "prod", status="error", limit=1)
        self.assertEqual([t["trace_id"] for t in traces], ["t-1", "t-2"])
        first = self.recorder.requests[0]
        self.assertEqual(json.loads(first["body"])["status"], "error")
        second = self.recorder.requests[1]
        self.assertEqual(json.loads(second["body"])["cursor"], "cursor-1")

    def test_tables_records_and_evals(self):
        self.recorder.push(200, {"table": "notes", "version": 1})
        self.client.put_table_schema(
            "acme",
            "prod",
            "notes",
            {"table": "notes", "version": 1, "primary_key": "id", "fields": []},
        )
        self.assertEqual(
            self.last()["path"], "/v1/tables/acme/prod/notes/schema"
        )

        self.recorder.push(200, {"written": 1})
        self.client.put_records("acme", "prod", "notes", [{"id": "r-1"}])
        self.assertEqual(json.loads(self.last()["body"]), {"records": [{"id": "r-1"}]})

        self.recorder.push(200, {"records": [{"id": "r-1"}], "scanned_segments": 1})
        result = self.client.query_records(
            "acme", "prod", "notes", projection=["id"], limit=10
        )
        self.assertEqual(result["records"][0]["id"], "r-1")
        self.assertEqual(
            json.loads(self.last()["body"]),
            {"limit": 10, "projection": ["id"]},
        )

        self.recorder.push(200, {"written": 2, "table": "inspect_ai_samples"})
        self.client.ingest_eval("acme", "evals", {"eval": {}, "samples": []})
        self.assertEqual(
            json.loads(self.last()["body"])["tenant_id"],
            "acme",
        )

    def test_metrics_returns_text(self):
        self.recorder.push(
            200,
            "tracelake_requests_total{operation=\"search\",outcome=\"ok\"} 1\n",
            "text/plain; version=0.0.4; charset=utf-8",
        )
        text = self.client.metrics()
        self.assertIn('operation="search"', text)

    def test_limits_and_identifiers_are_validated_locally(self):
        with self.assertRaises(ValueError):
            self.client.aggregate_spans("acme", "prod", limit=1001)
        with self.assertRaises(ValueError):
            self.client.query_records("acme", "prod", "notes", limit=1001)
        with self.assertRaises(ValueError):
            self.client.get_trace("", "prod", "t-1")
        self.assertEqual(self.recorder.requests, [])


if __name__ == "__main__":
    unittest.main()
