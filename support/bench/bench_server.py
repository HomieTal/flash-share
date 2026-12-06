"""Throughput bench server: GET serves a file, PUT/POST counts uploaded bytes."""
import http.server
import sys
import time

FILE = r"C:\Users\ASUS\Desktop\flash-share\support\bench\big1g.bin"
PORT = 8123


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        with open(FILE, "rb") as f:
            data = f.read()
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Content-Type", "application/octet-stream")
        self.end_headers()
        t0 = time.time()
        try:
            self.wfile.write(data)
        except BrokenPipeError:
            pass
        dt = time.time() - t0
        if dt > 0:
            print(f"GET done: {len(data)/1e6:.1f} MB in {dt:.2f}s = {len(data)/dt/1e6:.1f} MB/s", flush=True)

    def do_PUT(self):
        n = int(self.headers.get("Content-Length", 0))
        got = 0
        t0 = time.time()
        while got < n:
            chunk = self.rfile.read(min(65536, n - got))
            if not chunk:
                break
            got += len(chunk)
        dt = time.time() - t0
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()
        if dt > 0:
            print(f"PUT done: {got/1e6:.1f} MB in {dt:.2f}s = {got/dt/1e6:.1f} MB/s", flush=True)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    bind = sys.argv[1] if len(sys.argv) > 1 else "0.0.0.0"
    srv = http.server.ThreadingHTTPServer((bind, PORT), Handler)
    print(f"serving on {bind}:{PORT}", flush=True)
    srv.serve_forever()
