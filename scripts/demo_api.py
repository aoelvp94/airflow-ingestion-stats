"""Paginated JSON API: GET /events?page=1&page_size=1000. Standard library only."""

from __future__ import annotations

import gzip
import json
import math
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

TOTAL_EVENTS = 2350


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        url = urlsplit(self.path)
        if url.path != "/events":
            self.send_error(404)
            return
        params = parse_qs(url.query)
        page, size = int(params.get("page", ["1"])[0]), int(params.get("page_size", ["1000"])[0])
        ids = range((page - 1) * size + 1, min(page * size, TOTAL_EVENTS) + 1)
        body = json.dumps(
            {
                "page": page,
                "total_pages": math.ceil(TOTAL_EVENTS / size),
                "data": [{"id": i, "type": f"type-{i % 7}"} for i in ids],
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        if "gzip" in self.headers.get("Accept-Encoding", ""):
            body = gzip.compress(body)
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    ThreadingHTTPServer(("", 8000), Handler).serve_forever()
