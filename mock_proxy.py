"""
mock_proxy.py — tiny real HTTP proxy for offline egress testing
================================================================
A genuine forwarding proxy (HTTP CONNECT tunnel + absolute-URI GET)
so the full chain

    server → proxy (this) → mock playground

can be proven without any internet access. It logs every connection —
watch it print while /test validates or /chat streams, that's your
egress going through the proxy.

Run:  python mock_proxy.py          # :8801
"""
import os
import select
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("MOCK_PROXY_PORT", "8801"))
LOG = threading.Semaphore(1)
STATS = {"connects": 0, "gets": 0, "bytes": 0}


def _log(msg):
    with LOG:
        print(f"[mock-proxy] {msg}", flush=True)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):          # silence default stderr noise
        pass

    # ── CONNECT: open a raw tunnel (used for WebSocket) ──────────
    def do_CONNECT(self):
        try:
            host, port = self.path.split(":")
            up = socket.create_connection((host, int(port)), timeout=10)
        except Exception as e:
            _log(f"CONNECT {self.path} → REFUSED ({e})")
            try:
                self.send_error(502, "upstream refused")
            except Exception:
                pass
            return
        STATS["connects"] += 1
        _log(f"CONNECT {self.path} → tunnel open "
             f"(#{STATS['connects']})")
        try:
            self.send_response(200, "Connection Established")
            self.end_headers()
            self._relay(self.connection, up)
        except Exception:
            pass
        finally:
            for s in (self.connection, up):
                try:
                    s.close()
                except Exception:
                    pass
            _log(f"CONNECT {self.path} → closed")

    # ── absolute-URI GET (plain HTTP through proxy) ──────────────
    def do_GET(self):
        STATS["gets"] += 1
        url = self.path
        _log(f"GET {url[:90]}")
        try:
            from urllib.parse import urlsplit
            u = urlsplit(url)
            host, port = u.hostname, u.port or (443 if u.scheme == "https" else 80)
            up = socket.create_connection((host, port), timeout=10)
            req = (f"GET {u.path or '/'}?{u.query} HTTP/1.1\r\n"
                   f"Host: {u.netloc}\r\nConnection: close\r\n\r\n")
            up.sendall(req.encode())
        except Exception as e:
            self.send_error(502, str(e))
            return
        try:
            self._relay(self.connection, up)
        except Exception:
            pass
        finally:
            for s in (self.connection, up):
                try:
                    s.close()
                except Exception:
                    pass

    def _relay(self, a: socket.socket, b: socket.socket):
        """Pump bytes both directions until either side closes."""
        sockets = [a, b]
        while True:
            r, _, x = select.select(sockets, [], sockets, 60)
            if x or not r:
                break
            for s in r:
                other = b if s is a else a
                try:
                    data = s.recv(65536)
                except Exception:
                    return
                if not data:
                    return
                STATS["bytes"] += len(data)
                other.sendall(data)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    print(f"[mock-proxy] HTTP+CONNECT proxy on 127.0.0.1:{PORT}")
    Server(("0.0.0.0", PORT), Handler).serve_forever()
