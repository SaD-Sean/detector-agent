"""Development-only callback receiver; no detection, metrics or report generation."""

from argparse import ArgumentParser
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import secrets
import threading


class CallbackHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, payload):
        data = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if self.path != "/results":
            self.reply(404, {"error": "use /results"})
            return
        token = self.server.callback_token
        if token and not secrets.compare_digest((self.headers.get("Authorization") or "").encode(),
                                                ("Bearer " + token).encode()):
            self.reply(401, {"error": "unauthorized"})
            return
        delivery_id = self.headers.get("Idempotency-Key")
        if not delivery_id or len(delivery_id) > 128:
            self.reply(400, {"error": "Idempotency-Key required (max 128 characters)"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 2 * 1024 * 1024:
                self.reply(413 if length > 2 * 1024 * 1024 else 400, {"error": "invalid body length"})
                return
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict):
                raise ValueError("expected JSON object")
            json.dumps(payload, allow_nan=False)
        except (ValueError, UnicodeError):
            self.reply(400, {"error": "expected finite JSON object"})
            return
        # Small bounded in-memory cache for development, NOT durable deduplication.
        # A real platform must atomically persist the key and result before returning 2xx.
        with self.server.delivery_lock:
            duplicate = delivery_id in self.server.delivery_ids
            if not duplicate:
                print(json.dumps({"delivery_id": delivery_id, "payload": payload}, ensure_ascii=False), flush=True)
                self.server.delivery_ids[delivery_id] = None
                if len(self.server.delivery_ids) > 4096:
                    self.server.delivery_ids.popitem(last=False)
        # Duplicates must also return 2xx, not 409 (which the agent treats as permanent failure).
        self.reply(200, {"accepted": True, "duplicate": duplicate})


def make_server(host, port, token=None):
    server = ThreadingHTTPServer((host, port), CallbackHandler)
    server.callback_token = token
    server.delivery_ids = OrderedDict()
    server.delivery_lock = threading.Lock()
    return server


def main():
    parser = ArgumentParser(description="仅供联调的 HTTP 结果接收器；打印原始消息，不生成报告")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8200)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("port 必须为 1–65535")
    server = make_server(args.host, args.port, os.environ.get("DETECTOR_CALLBACK_TOKEN"))
    print("开发接收器监听 /results；仅限可信内网，不提供持久化或生产级鉴权管理。", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
