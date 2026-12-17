import collections
import concurrent.futures
import http.client
import os
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

hits = collections.Counter()
lock = threading.Lock()
started = threading.Event()
stream_end = threading.Event()
demo = "--demo" in sys.argv[2:]
continue_download = threading.Event()
first_bytes = {name: threading.Event() for name in ("Client A", "Client B")}
clock_start = time.monotonic()


def show(message):
    if demo:
        print(f"[{time.monotonic() - clock_start:5.2f}s] {message}", flush=True)


blob = bytes(range(256)) * 4096
origin_chunk_size = 32 * 1024


class Origin(BaseHTTPRequestHandler):
    def do_GET(self):
        assert self.request_version == "HTTP/1.0"
        with lock:
            hits[self.path] += 1
            if demo and self.path == "/slow":
                show(f"Origin: GET /slow #{hits[self.path]}")
        status = 302 if self.path == "/redirect" else 200
        body = blob if self.path in ("/slow", "/solo") else b"hello\n"
        self.send_response(status)
        self.send_header("Content-Type", "application/octet-stream" if body is blob else "text/plain")
        if status == 302:
            self.send_header("Location", "/fast")
        if self.path == "/large":
            self.send_header("Content-Length", str(33 * 1024 * 1024))
            self.end_headers()
            return
        if self.path != "/eof":
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body is blob:
            for i in range(0, len(body), origin_chunk_size):
                self.wfile.write(body[i:i + origin_chunk_size])
                if self.path == "/slow":
                    started.set()
                    if demo and i == 0:
                        show("Origin: sent 32 KiB and paused; the rest of the file stays on the server")
                        assert continue_download.wait(5)
                        show("Origin: resuming the same GET")
                time.sleep(0.035)
            if self.path == "/slow":
                stream_end.set()
        else:
            self.wfile.write(body)

    def log_message(self, *_):
        pass


def target(path):
    return f"http://127.0.0.1:{origin.server_port}{path}"


def get(path, early=False, label=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=8)
    try:
        conn.request("GET", target(path))
        response = conn.getresponse()
        initial_size = origin_chunk_size if label else 1024
        first = response.read(initial_size)
        if early:
            assert first == blob[:initial_size] and not stream_end.is_set()
        if label:
            show(f"{label}: received {len(first) // 1024} KiB of 1024 KiB")
            first_bytes[label].set()
        return response.status, response.getheader("Content-Type"), first + response.read()
    finally:
        conn.close()


def reset_client(path):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as conn:
        conn.sendall(f"GET {target(path)} HTTP/1.0\r\n\r\n".encode())
        assert conn.recv(4096).startswith(b"HTTP/1.0 200")
        conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))


origin = ThreadingHTTPServer(("127.0.0.1", 0), Origin)
threading.Thread(target=origin.serve_forever, daemon=True).start()
with socket.socket() as vacant:
    vacant.bind(("127.0.0.1", 0))
    port = vacant.getsockname()[1]
binary = os.path.abspath(sys.argv[1])
proc = subprocess.Popen([binary, str(port), "3"], stderr=subprocess.PIPE, text=True)
try:
    assert proc.stderr.readline().startswith("Listening")
    if demo:
        show(f"Proxy :{port}  ->  Origin :{origin.server_port}")
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            show("Client A: requesting 1 MiB file")
            a = pool.submit(get, "/slow", True, "Client A")
            try:
                assert first_bytes["Client A"].wait(3)
                time.sleep(0.35)
                show("Client B: requesting the same file while A is downloading")
                b = pool.submit(get, "/slow", True, "Client B")
                assert first_bytes["Client B"].wait(3)
                assert not a.done() and not b.done() and not stream_end.is_set()
                with lock:
                    assert hits["/slow"] == 1
                show("PROOF: B got the same 32 KiB from the shared cache while A is still downloading")
                show("PROOF: origin is still paused; GET /slow count = 1")
                assert get("/fast") == (200, "text/plain", b"hello\n")
                assert not stream_end.is_set()
                show("Independent request: HTTP 200 while origin is still paused")
            finally:
                continue_download.set()
            assert a.result() == b.result() == (200, "application/octet-stream", blob)
        show(f"Both clients received identical files: {len(blob):,} bytes each")
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as pool:
            reset_client("/slow")
            assert started.wait(2)
            jobs = [pool.submit(get, "/slow", True) for _ in range(20)]
            assert get("/fast") == (200, "text/plain", b"hello\n")
            assert not stream_end.is_set()
            assert all(job.result() == (200, "application/octet-stream", blob) for job in jobs)
    assert hits["/slow"] == 1
    assert get("/slow")[2] == blob and hits["/slow"] == 1
    if demo:
        show(f"Client C: full cache hit; origin GET /slow total = {hits['/slow']}")
    else:
        print("PASS 20 concurrent readers, first client reset, streaming, binary MIME, independent request, cache hit")

    reset_client("/solo")
    time.sleep(1.3)
    assert get("/solo")[2] == blob and hits["/solo"] == 1
    assert get("/eof")[2] == b"hello\n"
    assert get("/redirect")[0] == get("/redirect")[0] == 302 and hits["/redirect"] == 2
    assert get("/large")[0] == 502
    show("33 MiB response exceeds 32 MiB limit: HTTP 502; proxy keeps serving")
    print("PASS sole-client reset, EOF framing, non-200 bypass, oversized response")

    for i in range(12):
        assert get(f"/item{i}")[0] == 200
    assert get("/item11")[0] == 200 and hits["/item11"] == 1
    assert get("/item0")[0] == 200 and hits["/item0"] == 2
    print("PASS LRU eviction and continued operation")

    with socket.create_connection(("127.0.0.1", port)) as idle:
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=3) == 0
    assert "exceeds cache limit" in proc.stderr.read()
    print("PASS SIGTERM with open session")
finally:
    if proc.poll() is None:
        proc.kill()
        proc.wait()
    origin.shutdown()
    origin.server_close()
