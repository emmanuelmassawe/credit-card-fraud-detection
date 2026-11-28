from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from typing import Callable

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, REGISTRY, generate_latest


def start_health_server(
    host: str,
    port: int,
    is_alive: Callable[[], bool],
    is_ready: Callable[[], bool],
    registry: CollectorRegistry = REGISTRY,
) -> ThreadingHTTPServer:
    """Start background HTTP server exposing /healthz, /readyz, and /metrics."""

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):  # noqa: A003
            return

        def do_GET(self):  # noqa: N802
            if self.path == "/healthz":
                ok = is_alive()
                self._send_json(200 if ok else 503, {"status": "alive" if ok else "stopped"})
            elif self.path == "/readyz":
                ok = is_ready()
                self._send_json(200 if ok else 503, {"status": "ready" if ok else "not_ready"})
            elif self.path == "/metrics":
                payload = generate_latest(registry)
                self.send_response(200)
                self.send_header("Content-Type", CONTENT_TYPE_LATEST)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            else:
                self._send_json(404, {"error": "not_found"})

        def _send_json(self, code: int, body: dict) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    server = ThreadingHTTPServer((host, port), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server
