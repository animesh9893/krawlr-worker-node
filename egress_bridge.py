"""Home egress bridge: a loopback HTTP proxy that carries a job's traffic to the control plane's egress gateway.

The runner starts one bridge per job that has a home-egress session and points the task at it
(`http://kr:<random>@127.0.0.1:<port>`). Each proxied connection (CONNECT for https, absolute-URI requests for http)
becomes one WebSocket to the gateway, signed with the session secret:

    X-Egress-Session, X-Egress-Target (host:port), X-Egress-Ts, X-Egress-Nonce,
    X-Egress-Signature = hex HMAC-SHA256(token, "krawlr-egress-v1\\n<sid>\\n<ts>\\n<nonce>\\n<target>")

The session token never leaves this process: not on the wire, not in the task's environment, not in logs.
The bridge listens on 127.0.0.1 only and asks for a per-job random password, so nothing else on the machine can use it.
It is stopped as soon as the job finishes; the gateway also refuses the session the moment the job is submitted.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import re
import secrets
import socket
import threading
import time
from typing import Callable
from urllib.parse import urlsplit

from websockets.exceptions import InvalidStatus, WebSocketException
from websockets.sync.client import ClientConnection, connect

SIG_VERSION = "krawlr-egress-v1"
MAX_HEAD = 32 * 1024
CHUNK = 64 * 1024
TARGET_RE = re.compile(r"^(\[[0-9a-fA-F:.]+\]|[A-Za-z0-9.-]{1,253}):\d{1,5}$")
GATEWAY_CONNECT_TIMEOUT = 4      # per gateway address; a dead edge address must not stall the stream
HOP_HEADERS = {b"proxy-authorization", b"proxy-connection", b"connection", b"keep-alive", b"te", b"trailer",
               b"upgrade", b"proxy-authenticate"}


def sign(token: str, session_id: str, ts: str, nonce: str, target: str) -> str:
    msg = "\n".join((SIG_VERSION, session_id, ts, nonce, target)).encode()
    return hmac.new(token.encode(), msg, hashlib.sha256).hexdigest()


class EgressError(Exception):
    pass


class EgressBridge:
    def __init__(self, url: str, session_id: str, token: str, log: Callable[[str], None] | None = None) -> None:
        if url.startswith(("https://", "http://")):          # same endpoint, written as a web URL
            url = "ws" + url[len("http"):]
        u = urlsplit(url)
        if u.scheme != "wss" and not (u.scheme == "ws" and u.hostname in ("127.0.0.1", "localhost")):
            raise EgressError("egress gateway URL must be wss:// (plain ws only for local tests)")
        self.url = url
        self.session_id = session_id
        self._token = token
        self._log = log or (lambda _m: None)
        self.user = "kr"
        self.password = secrets.token_urlsafe(24)
        self._expected_auth = b"Basic " + base64.b64encode(f"{self.user}:{self.password}".encode())
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(256)
        self.port = self._srv.getsockname()[1]
        self._closed = threading.Event()
        self._lock = threading.Lock()
        self._open: set[object] = set()
        self.refusals = 0
        self.last_refusal: str | None = None
        self._gw_host = u.hostname or ""
        self._gw_port = u.port or (443 if u.scheme == "wss" else 80)
        self._good_addr: str | None = None      # the gateway address that answered last
        self.streams = 0

    @property
    def proxy_url(self) -> str:
        return f"http://{self.user}:{self.password}@127.0.0.1:{self.port}"

    # ------------------------------------------------------------ lifecycle
    def start(self) -> "EgressBridge":
        threading.Thread(target=self._accept_loop, name="egress-accept", daemon=True).start()
        return self

    def stop(self) -> None:
        self._closed.set()
        try:
            self._srv.close()
        except OSError:
            pass
        with self._lock:
            items = list(self._open)
            self._open.clear()
        for it in items:
            try:
                it.close()  # type: ignore[attr-defined]
            except Exception:
                pass
        self._token = ""

    def _track(self, obj: object) -> None:
        with self._lock:
            if self._closed.is_set():
                obj.close()  # type: ignore[attr-defined]
                raise EgressError("bridge stopped")
            self._open.add(obj)

    def _untrack(self, obj: object) -> None:
        with self._lock:
            self._open.discard(obj)
        try:
            obj.close()  # type: ignore[attr-defined]
        except Exception:
            pass

    def _accept_loop(self) -> None:
        while not self._closed.is_set():
            try:
                conn, _ = self._srv.accept()
            except OSError:
                return
            threading.Thread(target=self._handle, args=(conn,), name="egress-conn", daemon=True).start()

    # ------------------------------------------------------------ one proxied connection
    def _handle(self, conn: socket.socket) -> None:
        ws: ClientConnection | None = None
        try:
            self._track(conn)
            conn.settimeout(30)
            head, rest = _read_head(conn)
            if head is None:
                return
            lines = head.split(b"\r\n")
            parts = lines[0].split(b" ")
            if len(parts) != 3:
                return _reply(conn, 400, "Bad Request")
            method, target, version = parts
            headers = [ln for ln in lines[1:] if ln]
            auth = next((ln.split(b":", 1)[1].strip() for ln in headers if ln.lower().startswith(b"proxy-authorization:")), b"")
            if not hmac.compare_digest(auth, self._expected_auth):
                return _reply(conn, 407, "Proxy Authentication Required", [b'Proxy-Authenticate: Basic realm="krawlr"'])

            if method == b"CONNECT":
                dest = target.decode("ascii", "replace").lower()
                if not TARGET_RE.match(dest):
                    return _reply(conn, 400, "Bad Request")
                ws = self._dial(dest)
                if ws is None:
                    return _reply(conn, 502, "Bad Gateway", [f"X-Krawlr-Egress: {self.last_refusal}".encode()])
                conn.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                first = rest
            else:
                u = urlsplit(target.decode("ascii", "replace"))
                if u.scheme != "http" or not u.hostname:
                    return _reply(conn, 400, "Bad Request")
                host = u.hostname.lower()
                dest = f"[{host}]:{u.port or 80}" if ":" in host else f"{host}:{u.port or 80}"
                if not TARGET_RE.match(dest):
                    return _reply(conn, 400, "Bad Request")
                path = (u.path or "/") + (f"?{u.query}" if u.query else "")
                kept = [ln for ln in headers if ln.split(b":", 1)[0].strip().lower() not in HOP_HEADERS]
                first = b"\r\n".join([method + b" " + path.encode() + b" " + version, *kept, b"Connection: close", b"", b""]) + rest
                ws = self._dial(dest)
                if ws is None:
                    return _reply(conn, 502, "Bad Gateway", [f"X-Krawlr-Egress: {self.last_refusal}".encode()])
            self._pipe(conn, ws, first)
        except (OSError, EgressError, WebSocketException):
            pass
        finally:
            if ws is not None:
                self._untrack(ws)
            self._untrack(conn)

    def _gateway_socket(self) -> socket.socket:
        """TCP connection to the gateway. The gateway's name has several edge addresses and one of them can be
        unreachable from a given network; trying each with a short timeout (the last good one first) keeps a dead
        address from stalling every other stream until the WebSocket open timeout."""
        infos = socket.getaddrinfo(self._gw_host, self._gw_port, type=socket.SOCK_STREAM)
        addrs = list(dict.fromkeys(i[4][0] for i in sorted(infos, key=lambda i: i[0] != socket.AF_INET)))
        if self._good_addr in addrs:
            addrs.remove(self._good_addr)
            addrs.insert(0, self._good_addr)
        last: OSError | None = None
        for a in addrs[:6]:
            try:
                sock = socket.create_connection((a, self._gw_port), timeout=GATEWAY_CONNECT_TIMEOUT)
            except OSError as exc:
                last = exc
                if a == self._good_addr:
                    self._good_addr = None
                continue
            sock.settimeout(None)
            self._good_addr = a
            return sock
        raise last or OSError("gateway has no address")

    def _dial(self, dest: str) -> ClientConnection | None:
        if self._closed.is_set() or not self._token:
            return None
        ts, nonce = str(int(time.time())), secrets.token_hex(16)
        headers = {
            "X-Egress-Session": self.session_id,
            "X-Egress-Target": dest,
            "X-Egress-Ts": ts,
            "X-Egress-Nonce": nonce,
            "X-Egress-Signature": sign(self._token, self.session_id, ts, nonce, dest),
        }
        try:
            sock = self._gateway_socket()
            ws = connect(self.url, sock=sock, additional_headers=headers, open_timeout=20, close_timeout=3, max_size=2**20,
                         compression=None, user_agent_header="krawlr-egress-bridge", ping_interval=20, ping_timeout=30)
        except InvalidStatus as exc:
            reason = _refusal_reason(exc)
            self.refusals += 1
            if reason != self.last_refusal:
                self._log(f"home egress refused a stream: {reason}")     # destination is not logged (public CI logs)
            self.last_refusal = reason
            return None
        except (OSError, WebSocketException, TimeoutError) as exc:
            self.refusals += 1
            reason = f"gateway_unreachable ({exc.__class__.__name__}: {str(exc)[:120]})"
            if reason != self.last_refusal:
                self._log(f"home egress could not reach the gateway: {reason}")
            self.last_refusal = reason
            return None
        self._track(ws)
        self.streams += 1
        return ws

    def _pipe(self, conn: socket.socket, ws: ClientConnection, first: bytes) -> None:
        conn.settimeout(None)
        if first:
            ws.send(first)

        def down() -> None:
            try:
                for msg in ws:
                    if isinstance(msg, str):
                        break
                    conn.sendall(msg)
            except (OSError, WebSocketException):
                pass
            finally:
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

        t = threading.Thread(target=down, name="egress-down", daemon=True)
        t.start()
        try:
            while True:
                data = conn.recv(CHUNK)
                if not data:
                    break
                ws.send(data)
        except (OSError, WebSocketException):
            pass
        finally:
            try:
                ws.close()
            except Exception:
                pass
            t.join(timeout=5)


def _read_head(conn: socket.socket) -> tuple[bytes | None, bytes]:
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = conn.recv(4096)
        if not chunk:
            return None, b""
        buf += chunk
        if len(buf) > MAX_HEAD:
            _reply(conn, 431, "Request Header Fields Too Large")
            return None, b""
    head, _, rest = buf.partition(b"\r\n\r\n")
    return head, rest


def _reply(conn: socket.socket, code: int, text: str, extra: list[bytes] | None = None) -> None:
    lines = [f"HTTP/1.1 {code} {text}".encode(), *(extra or []), b"Content-Length: 0", b"Connection: close", b"", b""]
    try:
        conn.sendall(b"\r\n".join(lines))
    except OSError:
        pass


def _refusal_reason(exc: InvalidStatus) -> str:
    try:
        body = exc.response.body.decode("utf-8", "replace")
        m = re.search(r'"detail"\s*:\s*"([a-z_]+)"', body)
        if m:
            return m.group(1)
    except Exception:
        pass
    return f"http_{exc.response.status_code}"
