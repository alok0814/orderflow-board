# -*- coding: utf-8 -*-
"""GET /api/board — 全銘柄ボード（Vercel Python サーバーレス関数）"""
import json
import os
import sys
from http.server import BaseHTTPRequestHandler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _lib import build_board  # noqa: E402


class handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        try:
            obj = build_board()
            status = 200
        except Exception as e:  # 500を素で返さず、理由をJSONで返す
            obj = {"error": "board build failed", "detail": str(e)}
            status = 500
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        # ブラウザ側は60秒リフレッシュ。CDNには載せず、短い共有キャッシュのみ許可
        self.send_header("Cache-Control", "s-maxage=30, stale-while-revalidate=60")
        self.end_headers()
        self.wfile.write(body)
