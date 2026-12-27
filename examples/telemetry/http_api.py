"""Loopback-only HTTP adapter for one telemetry archive."""

import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qsl


def _query(archive, query):
    pairs = parse_qsl(query, keep_blank_values=True, strict_parsing=True,
                      errors="strict", max_num_fields=4)
    args = dict(pairs)
    required = {"sensor", "from_ms", "to_ms"}
    if (len(args) != len(pairs) or not required <= args.keys() <= required | {"limit"}
            or not args["sensor"].strip()):
        raise ValueError("Expected sensor, from_ms, to_ms and optional limit")
    return archive.query(args["sensor"], int(args["from_ms"]), int(args["to_ms"]),
                         int(args.get("limit", 1000)))


def build_server(archive, port: int) -> HTTPServer:
    class Handler(BaseHTTPRequestHandler):
        timeout = 10

        def _dispatch(self):
            port = self.server.server_port
            host = self.headers.get("Host")
            if (host not in (f"127.0.0.1:{port}", f"localhost:{port}")
                    or len(self.headers.get_all("Host", [])) != 1
                    or any(o != f"http://{host}" for o in self.headers.get_all("Origin", []))
                    or self.headers.get("Sec-Fetch-Site") in ("cross-site", "same-site")):
                return 403, {"error": "Local requests only"}

            if "Transfer-Encoding" in self.headers or len(self.headers.get_all("Content-Length", [])) > 1:
                raise ValueError("Unsupported body framing")
            length = int(self.headers.get("Content-Length", "0"))
            if length > 1024 * 1024:
                return 413, {"error": "Body exceeds 1 MiB"}
            if length < 0 or (length and self.command == "GET"):
                raise ValueError("Unexpected body")

            path, _, query = self.path.partition("?")
            if self.command == "GET" and path == "/measurements":
                return 200, _query(archive, query)
            if query:
                raise ValueError("Unexpected query parameters")
            if self.command == "GET" and path == "/status":
                return 200, archive.status()
            if self.command == "POST" and path == "/flush":
                if length:
                    raise ValueError("Expected an empty body")
                return 200, archive.flush()
            if self.command == "POST" and path == "/measurements":
                if self.headers.get_content_type() != "application/json":
                    return 415, {"error": "Expected application/json"}
                body = self.rfile.read(length)
                if len(body) != length:
                    raise ValueError("Incomplete body")
                rows = json.loads(body.decode("utf-8"))
                if not isinstance(rows, list):
                    raise ValueError("Expected an array of measurements")
                return 200, archive.append(rows)
            return 404, {"error": "Unknown endpoint"}

        def _handle(self):
            try:
                status, result = self._dispatch()
                data = json.dumps(result, allow_nan=False).encode()
            except ValueError as exc:
                status, data = 400, json.dumps({"error": str(exc)}).encode()
            except Exception:
                status, data = 500, b'{"error":"Internal server error"}'
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = _handle

    return HTTPServer(("127.0.0.1", port), Handler)


def serve(archive, port: int):
    with build_server(archive, port) as server:
        print(f"Serving on http://127.0.0.1:{server.server_port}", flush=True)
        server.serve_forever()
