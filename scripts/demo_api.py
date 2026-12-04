"""Paginated JSON API: GET /events?page=1&page_size=1000. Standard library only."""

from __future__ import annotations

import gzip
import json
import math
import os
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

TOTAL_EVENTS = int(os.environ.get("TOTAL_EVENTS", "2350"))
HOST = os.environ.get("HOST", "")
PORT = int(os.environ.get("PORT", "8000"))


@lru_cache(maxsize=8)
def render(page: int, size: int, compressed: bool) -> bytes:
    ids = range((page - 1) * size + 1, min(page * size, TOTAL_EVENTS) + 1)
    body = json.dumps(
        {
            "page": page,
            "total_pages": math.ceil(TOTAL_EVENTS / size),
            "data": [{"id": i, "type": f"type-{i % 7}"} for i in ids],
        }
    ).encode()
    return gzip.compress(body) if compressed else body


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        url = urlsplit(self.path)
        if url.path != "/events":
            self.send_error(404)
            return
        params = parse_qs(url.query)
        page, size = int(params.get("page", ["1"])[0]), int(params.get("page_size", ["1000"])[0])
        compressed = "gzip" in self.headers.get("Accept-Encoding", "")
        body = render(page, size, compressed)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        if compressed:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
