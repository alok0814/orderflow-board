# -*- coding: utf-8 -*-
"""GET /api/stock?t=7203 — 個別銘柄の5分足＋ゾーン（Vercel Python 関数）"""
import json
import os
import sys
import urllib.parse
from http.server import BaseHTTPRequestHandler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _lib import build_stock  # noqa: E402


class handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _send_json(self, obj, status=200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "s-maxage=30, stale-while-revalidate=60")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        ticker = (qs.get("t") or [""])[0]
        try:
            out = build_stock(ticker)
        except Exception as e:
            self._send_json({"error": "stock build failed", "detail": str(e)}, status=500)
            return
        if out is None:
            self._send_json({"error": "unknown ticker"}, status=404)
        else:
            self._send_json(out)
