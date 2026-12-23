"""Two local OpenAI-compatible fixtures. Run separately from the gateway."""
import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Fixture(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            return self.send_error(404)
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        primary = self.server.server_port == 18081
        print("primary" if primary else "backup", "received a request", flush=True)
        base = dict(id="chatcmpl-demo", created=1, model=request["model"])
        if request.get("stream"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            choice = dict(index=0, delta={"content": "hello"}, finish_reason=None)
            chunk = dict(base, object="chat.completion.chunk", choices=[choice])
            self.event(json.dumps(chunk))
            if primary:
                time.sleep(0.15)
                self.close_connection = True  # missing final chunk
            else:
                self.event("[DONE]")
                self.wfile.write(b"0\r\n\r\n")
            return
        if primary:
            return self.reply(429, {"error": {"type": "rate_limit_error", "message": "busy"}})
        message = {"role": "assistant", "content": "hello from backup"}
        choice = dict(index=0, message=message, finish_reason="stop")
        self.reply(200, dict(base, object="chat.completion", choices=[choice]))

    def reply(self, status, value):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def event(self, value):
        data = f"data: {value}\n\n".encode()
        self.wfile.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")
        self.wfile.flush()


if __name__ == "__main__":
    with ThreadingHTTPServer(("127.0.0.1", 18081), Fixture) as first, \
         ThreadingHTTPServer(("127.0.0.1", 18082), Fixture) as second:
        threading.Thread(target=first.serve_forever, daemon=True).start()
        print("Listening on loopback ports 18081 and 18082", file=sys.stderr)
        try:
            second.serve_forever()
        except KeyboardInterrupt:
            first.shutdown()
