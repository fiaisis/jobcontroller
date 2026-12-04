"""Record the job updates received by the test API."""

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, HTTPServer

updates: dict[str, list[dict]] = {}


class Handler(BaseHTTPRequestHandler):
    """Expose the recorded PATCH requests to the test harness."""

    def do_PATCH(self) -> None:
        """Accept authenticated job status updates."""
        if not self.path.startswith("/job/"):
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        if self.headers.get("Authorization") != "Bearer e2e-test-token":
            self.send_error(HTTPStatus.UNAUTHORIZED)
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        updates.setdefault(self.path, []).append(body)
        self.send_response(HTTPStatus.OK)
        self.end_headers()

    def do_GET(self) -> None:
        """Return the updates recorded for the queried job."""
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(updates.get(self.path, [])).encode())


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
