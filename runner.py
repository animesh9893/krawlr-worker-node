#!/usr/bin/env python3
"""Krawlr worker node.

A generic, stateless runner: it contains no target URLs, no scraping logic and no database
credentials. It leases jobs from the Krawlr control plane, runs the Python/cURL payload in an
isolated temp directory (with a cached virtualenv per requirements set; `browser` tasks are Python
Playwright/Patchright scripts, enabled with KRAWLR_SUPPORTS=python,curl,browser), uploads blobs, submits
results with an idempotent retry, and cleans up.

Configuration comes from environment variables (see .env.example) or CLI flags.

Task contract (Python payloads):
  * Env vars provided to the task: everything in the task's env_vars, plus
      KRAWLR_OUTPUT    path to write results JSON
      KRAWLR_BLOB_DIR  directory; every file written here is uploaded to the app's blob store
      KRAWLR_JOB_ID, KRAWLR_APP_ID, KRAWLR_ATTEMPT
      HTTP_PROXY/HTTPS_PROXY/ALL_PROXY and KRAWLR_PROXY_URL when the task has a proxy (the task's proxy URL, the
        worker's KRAWLR_PROXY, Tor, or the home egress bridge); KRAWLR_HOME_EGRESS=1 on home-egress tasks
  * KRAWLR_OUTPUT may contain either a JSON list of records, or an object:
      {"records": [...], "http_status": 200, "retry_after_seconds": null,
       "status": "success" | "failure", "error": "..."}
    Report {"http_status": 429, "retry_after_seconds": 120} to trigger a domain cooldown + retry.
  * A non-zero exit code marks the run as failed (retried per the task's retry policy).
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import platform
import random
import re
import secrets
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import requests

VERSION = "1.3.3"          # 1.1.0: job params (feeder), Tor; 1.2.0: browser tasks, per-task proxy; 1.3.0: home egress;
                           # 1.3.1: browser proxy forced for egress/Tor tasks, WebRTC leak guard, KRAWLR_PROXY_URL;
                           # 1.3.2: WebRTC guard as a page script too (Chrome stable and WebKit ignored the flags);
                           # 1.3.3: the lease is renewed until the result is uploaded
OUTPUT_LIMIT = 64 * 1024
INLINE_BODY_LIMIT = 256 * 1024
EX_TEMPFAIL = 75
FORBIDDEN_CURL_FLAGS = {"-o", "--output", "-O", "--remote-name", "-K", "--config", "-w", "--write-out",
                        "-D", "--dump-header", "--output-dir", "-T", "--upload-file"}
SAFE_PARENT_ENV = ("PATH", "HOME", "LANG", "LC_ALL", "TZ", "SYSTEMROOT", "TMPDIR", "SSL_CERT_FILE",
                   "REQUESTS_CA_BUNDLE", "PLAYWRIGHT_BROWSERS_PATH")


def log(msg: str) -> None:
    print(f"[krawlr {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def env_int(name: str, default: int) -> int:
    v = os.environ.get(name, "").strip()
    return int(v) if v else default


def tail(text: str, limit: int = OUTPUT_LIMIT) -> str:
    data = text.encode(errors="replace")
    if len(data) <= limit:
        return text
    return "[truncated]\n" + data[-limit:].decode(errors="ignore")


# ---------------------------------------------------------------------------- config
class Config:
    def __init__(self, args: argparse.Namespace) -> None:
        self.api_url = (args.api_url or os.environ.get("KRAWLR_API_URL", "")).rstrip("/")
        self.worker_key = os.environ.get("KRAWLR_WORKER_KEY") or None
        self.dev_token = os.environ.get("KRAWLR_DEV_TOKEN") or None
        self.worker_type = args.worker_type or os.environ.get("KRAWLR_WORKER_TYPE", "generic")
        default_id = f"{self.worker_type}-{socket.gethostname()}-{secrets.token_hex(3)}"
        self.worker_id = args.worker_id or os.environ.get("KRAWLR_WORKER_ID") or default_id
        self.proxy = os.environ.get("KRAWLR_PROXY") or None
        # Tor SOCKS proxy (e.g. socks5h://tor:9050). Setting it makes this worker advertise Tor to the control
        # plane, which then hands it tasks that have "Use Tor" on (and only workers with Tor get those).
        self.tor_proxy = os.environ.get("KRAWLR_TOR_PROXY") or None
        # Home egress: this worker may take tasks that must leave through the control plane's own connection.
        # Needs a per-worker key (the control plane never hands egress sessions to dev tokens) and `websockets`.
        self.home_egress = os.environ.get("KRAWLR_HOME_EGRESS", "") in ("1", "true", "yes") and bool(self.worker_key)
        self.poll_interval = args.poll_interval if args.poll_interval is not None else env_int("KRAWLR_POLL_INTERVAL", 10)
        # While the queue stays empty the wait between polls grows up to this many seconds (resets on a job).
        self.poll_max_interval = max(self.poll_interval, env_int("KRAWLR_POLL_MAX_INTERVAL", 30))
        self.max_runtime = args.max_runtime if args.max_runtime is not None else env_int("KRAWLR_MAX_RUNTIME", 0)
        self.max_jobs = args.max_jobs if args.max_jobs is not None else env_int("KRAWLR_MAX_JOBS", 0)
        self.idle_exit = args.idle_exit if args.idle_exit is not None else env_int("KRAWLR_IDLE_EXIT", 0)
        self.cache_dir = Path(os.environ.get("KRAWLR_CACHE_DIR", Path.home() / ".cache" / "krawlr"))
        self.venv_cache_max = env_int("KRAWLR_VENV_CACHE_MAX", 10)
        self.verbose = args.verbose or os.environ.get("KRAWLR_VERBOSE", "") in ("1", "true", "yes")
        self.supports = [s for s in os.environ.get("KRAWLR_SUPPORTS", "python,curl").split(",") if s]
        self.once = args.once
        if not self.api_url:
            sys.exit("KRAWLR_API_URL is required")
        if not (self.worker_key or self.dev_token):
            sys.exit("KRAWLR_WORKER_KEY (or KRAWLR_DEV_TOKEN for local dev) is required")

    def auth_headers(self) -> dict[str, str]:
        if self.worker_key:
            return {"X-Worker-Key": self.worker_key}
        return {"Authorization": f"Bearer {self.dev_token}"}


# ---------------------------------------------------------------------------- API client
class Api:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.s = requests.Session()
        self.s.headers.update({"User-Agent": f"krawlr-worker/{VERSION}", **cfg.auth_headers()})
        self.s.trust_env = False  # never route control-plane traffic through the task proxy

    def _url(self, path: str) -> str:
        return f"{self.cfg.api_url}{path}"

    def lease(self, max_timeout: int | None) -> dict[str, Any] | None:
        body: dict[str, Any] = {"worker_id": self.cfg.worker_id, "worker_type": self.cfg.worker_type,
                                "hostname": socket.gethostname(), "version": VERSION, "supports": self.cfg.supports,
                "tor": bool(self.cfg.tor_proxy), "home_egress": self.cfg.home_egress}
        if max_timeout:
            body["max_timeout_seconds"] = max(10, max_timeout)
        r = self.s.post(self._url("/api/v1/workers/lease"), json=body, timeout=30)
        if r.status_code == 204:
            return None
        if r.status_code in (401, 403):
            sys.exit(f"control plane rejected worker credentials ({r.status_code})")
        r.raise_for_status()
        return r.json()

    def heartbeat(self, job_token: str) -> bool:
        try:
            r = self.s.post(self._url("/api/v1/workers/heartbeat"), json={"job_token": job_token}, timeout=15)
            return r.status_code != 409
        except requests.RequestException:
            return True  # transient; keep running, the next beat may succeed

    def upload_blob(self, job_token: str, path: Path) -> str | None:
        for attempt in range(4):
            try:
                with path.open("rb") as fh:
                    r = self.s.post(self._url("/api/v1/workers/blobs"), headers={"X-Job-Token": job_token},
                                    files={"file": (path.name, fh)}, data={"label": path.name}, timeout=300)
                if r.status_code == 201:
                    return r.json()["id"]
                if r.status_code in (409, 413):
                    log(f"blob {path.name} rejected: {r.status_code} {r.text[:200]}")
                    return None
            except requests.RequestException as exc:
                log(f"blob upload error ({exc.__class__.__name__}), retrying")
            time.sleep(2 ** attempt)
        return None

    def submit(self, payload: dict[str, Any]) -> dict[str, Any] | None:
        """Submit with retries; the submission_id makes retries idempotent on the server."""
        delay = 2.0
        deadline = time.monotonic() + 300
        while True:
            try:
                r = self.s.post(self._url("/api/v1/workers/submit"), json=payload, timeout=120)
                if r.status_code == 200:
                    return r.json()
                if r.status_code in (401, 404, 409, 422):
                    log(f"submit rejected: {r.status_code} {r.text[:300]}")
                    return None
                log(f"submit got {r.status_code}, retrying")
            except requests.RequestException as exc:
                log(f"submit error ({exc.__class__.__name__}), retrying")
            if time.monotonic() + delay > deadline:
                log("giving up on submit; the lease sweeper will retry this job")
                return None
            time.sleep(delay + random.random())
            delay = min(delay * 2, 30)

    def dev_task(self, task_id: str) -> dict[str, Any]:
        r = self.s.get(self._url(f"/api/v1/dev/tasks/{task_id}"), timeout=30)
        r.raise_for_status()
        return r.json()


# ---------------------------------------------------------------------------- venv cache
def _venv_python(venv: Path) -> Path:
    return venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")


def ensure_venv(cfg: Config, requirements: list[str]) -> Path:
    """Return a python interpreter with `requirements` installed, cached by requirements hash."""
    reqs = sorted({r.strip() for r in requirements if r.strip()})
    key_src = json.dumps({"py": platform.python_version(), "reqs": reqs})
    key = hashlib.sha256(key_src.encode()).hexdigest()[:16]
    root = cfg.cache_dir / "venvs"
    root.mkdir(parents=True, exist_ok=True)
    venv = root / key
    ready = venv / ".krawlr-ready"
    lock_path = root / f"{key}.lock"
    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if ready.exists():
            os.utime(venv)
            return _venv_python(venv)
        if venv.exists():
            shutil.rmtree(venv)
        uv = shutil.which("uv")
        if uv:
            subprocess.run([uv, "venv", "--quiet", "--python", sys.executable, str(venv)], check=True)
            if reqs:
                subprocess.run([uv, "pip", "install", "--quiet", "--python", str(_venv_python(venv)), *reqs],
                               check=True, capture_output=True, text=True)
        else:
            subprocess.run([sys.executable, "-m", "venv", str(venv)], check=True)
            if reqs:
                subprocess.run([str(_venv_python(venv)), "-m", "pip", "install", "--quiet",
                                "--disable-pip-version-check", *reqs], check=True, capture_output=True, text=True)
        ready.write_text(key_src)
    _evict_venvs(root, cfg.venv_cache_max, keep=venv)
    return _venv_python(venv)


def _evict_venvs(root: Path, max_keep: int, keep: Path) -> None:
    venvs = sorted((p for p in root.iterdir() if p.is_dir()), key=lambda p: p.stat().st_mtime, reverse=True)
    for old in venvs[max_keep:]:
        if old != keep:
            shutil.rmtree(old, ignore_errors=True)


# ---------------------------------------------------------------------------- execution
class Heartbeat(threading.Thread):
    def __init__(self, api: Api, job_token: str, interval: int) -> None:
        super().__init__(daemon=True)
        self.api, self.token, self.interval = api, job_token, max(5, interval)
        self.stop = threading.Event()
        self.lost = False

    def run(self) -> None:
        while not self.stop.wait(self.interval):
            if not self.api.heartbeat(self.token):
                self.lost = True
                return


def tor_proxy_for(base: str, job_id: str, attempt: int = 1) -> str:
    """One Tor circuit per job attempt: Tor isolates streams by SOCKS username, so each attempt logs in with its
    own name. A retry therefore leaves a blocked exit IP behind and gets a fresh one."""
    scheme, _, rest = base.partition("://")
    rest = rest.rsplit("@", 1)[-1]
    return f"{scheme}://kr{job_id[-12:]}a{attempt}:x@{rest}"


def task_env(cfg: Config, job: dict[str, Any], workdir: Path) -> dict[str, str]:
    env = {k: os.environ[k] for k in SAFE_PARENT_ENV if k in os.environ}
    env.update({k: str(v) for k, v in (job["task"].get("env_vars") or {}).items()})
    # per-job parameters handed out by a feeder (for example the boards to scan); the reserved names stay ours
    env.update({k: str(v) for k, v in (job["task"].get("params") or {}).items() if not k.startswith("KRAWLR_")})
    env.update({
        "KRAWLR_OUTPUT": str(workdir / "output.json"),
        "KRAWLR_BLOB_DIR": str(workdir / "blobs"),
        "KRAWLR_JOB_ID": job.get("job_id", "local"),
        "KRAWLR_APP_ID": job.get("app_id", ""),
        "KRAWLR_ATTEMPT": str(job.get("attempt", 1)),
        "HOME": str(workdir / "home"),
        "TMPDIR": str(workdir / "tmp"),
        "PYTHONUNBUFFERED": "1",
    })
    proxy = job["task"].get("proxy_url") or cfg.proxy     # the task's own proxy wins over the worker's
    if job["task"].get("use_home_egress"):
        # fail closed: a home-egress task never falls back to this worker's own IP or its default proxy
        if not job.get("_egress_proxy"):
            raise RuntimeError("task needs home egress but no egress session is open")
        proxy = job["_egress_proxy"]
    if job["task"].get("use_tor"):
        if not cfg.tor_proxy:
            raise RuntimeError("task needs Tor but this worker has no KRAWLR_TOR_PROXY")
        proxy = tor_proxy_for(cfg.tor_proxy, job.get("job_id", "local"), int(job.get("attempt", 1)))
    for k in ("NO_PROXY", "no_proxy"):        # nothing may skip the proxy (task env_vars included)
        env.pop(k, None)
    if proxy:
        for k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY"):
            env[k] = proxy
        env["KRAWLR_PROXY_URL"] = proxy        # for libraries that ignore the standard variables (aiohttp, raw sockets)
    if job["task"].get("use_home_egress"):
        env["KRAWLR_HOME_EGRESS"] = "1"
    return env


# ---------------------------------------------------------------------------- browser tasks
# Runs in front of a browser task's script. It patches the one place every launch goes through (sync and async), so a
# plain `chromium.launch()` still gets the task's proxy and cannot leave through the worker's own IP by accident.
BROWSER_BOOTSTRAP = '''
import functools, importlib, inspect, json, os, runpy, sys

engine = os.environ["KRAWLR_BROWSER_ENGINE"]
channel = "chrome" if os.environ["KRAWLR_BROWSER"] == "chrome" else None
headless = os.environ["KRAWLR_HEADLESS"] == "1"
proxy = json.loads(os.environ.get("KRAWLR_BROWSER_PROXY") or "null")
# Home egress / Tor: the task's traffic MUST use this proxy, so the script cannot pick another one or go direct
force = os.environ.get("KRAWLR_BROWSER_PROXY_FORCE") == "1"
PROXY_FLAGS = ("--proxy-server", "--no-proxy-server", "--proxy-bypass-list", "--proxy-pac-url", "--proxy-auto-detect")
# WebRTC talks to STUN/TURN servers over UDP, around any HTTP proxy, and shows them the worker's own IP. Launch flags do
# not cover every browser (Chrome stable, WebKit), so each page also gets this: no ICE servers and relay-only, which
# leaves WebRTC nothing to contact. The API itself stays in place.
WEBRTC_GUARD = """(() => {
  const strip = c => Object.assign({}, c || {}, {iceServers: [], iceTransportPolicy: "relay"});
  for (const name of ["RTCPeerConnection", "webkitRTCPeerConnection", "mozRTCPeerConnection"]) {
    const O = window[name];
    if (typeof O !== "function" || O.__krawlr) continue;
    const W = function RTCPeerConnection(c, ...rest) { return new O(strip(c), ...rest); };
    W.prototype = O.prototype;
    Object.setPrototypeOf(W, O);
    Object.defineProperty(W, "__krawlr", {value: true});
    try { Object.defineProperty(O.prototype, "constructor", {value: W, configurable: true, writable: true}); } catch (e) {}
    const sc = O.prototype.setConfiguration;
    if (sc) O.prototype.setConfiguration = function (c) { return sc.call(this, strip(c)); };
    window[name] = W;
  }
})();"""


def guarded(result, context_of):
    """Add the WebRTC guard to the context that a launch / new_context / new_page call returns (sync or async)."""
    if inspect.isawaitable(result):
        async def run():
            obj = await result
            await context_of(obj).add_init_script(script=WEBRTC_GUARD)
            return obj
        return run()
    context_of(result).add_init_script(script=WEBRTC_GUARD)
    return result


def patch(cls, name):
    original = getattr(cls, name)

    @functools.wraps(original)
    def launch(self, *args, **kwargs):      # the async API's coroutine is returned as it is, for the caller to await
        if proxy and (force or not kwargs.get("proxy")):
            kwargs["proxy"] = proxy
        if kwargs.get("headless") is None:
            kwargs["headless"] = headless
        if channel and self.name == "chromium" and not kwargs.get("channel"):
            kwargs["channel"] = channel
        if proxy and self.name == "chromium":
            flags = [a for a in (kwargs.get("args") or []) if not (force and str(a).startswith(PROXY_FLAGS))]
            if not any(str(a).startswith("--force-webrtc-ip-handling-policy") for a in flags):
                # WebRTC would otherwise send UDP straight out and show sites the worker's own IP
                flags.append("--force-webrtc-ip-handling-policy=disable_non_proxied_udp")
            kwargs["args"] = flags
        if proxy and self.name == "firefox":
            prefs = dict(kwargs.get("firefox_user_prefs") or {})
            prefs["media.peerconnection.ice.proxy_only"] = True
            if force:
                prefs = {k: v for k, v in prefs.items() if not k.startswith("network.proxy.")}
            kwargs["firefox_user_prefs"] = prefs
        result = original(self, *args, **kwargs)
        if proxy and name == "launch_persistent_context":
            return guarded(result, lambda ctx: ctx)
        return result

    setattr(cls, name, launch)


def new_context(cls, name, context_of):
    original = getattr(cls, name)

    @functools.wraps(original)
    def call(self, *args, **kwargs):
        if force:
            kwargs.pop("proxy", None)       # a per-context proxy would replace the forced one
        return guarded(original(self, *args, **kwargs), context_of)

    setattr(cls, name, call)


def refuse(cls, name):
    def call(self, *args, **kwargs):        # a remote browser would not use this machine's proxy at all
        raise RuntimeError(f"{name}() is not allowed in a home egress / Tor task")

    setattr(cls, name, call)


# the public classes: their location is part of the API, unlike the private modules, which moved between releases
for api in ("sync_api", "async_api"):
    mod = importlib.import_module(f"{engine}.{api}")
    patch(mod.BrowserType, "launch")
    patch(mod.BrowserType, "launch_persistent_context")
    if proxy:
        new_context(mod.Browser, "new_context", lambda ctx: ctx)
        new_context(mod.Browser, "new_page", lambda page: page.context)
    if force:
        refuse(mod.BrowserType, "connect")
        refuse(mod.BrowserType, "connect_over_cdp")
sys.argv = ["task.py"]
runpy.run_path("task.py", run_name="__main__")
'''
_installed_browsers: set[tuple[str, str]] = set()


def browser_proxy(proxy: str, from_tor: bool) -> dict[str, str]:
    """Turn a proxy URL into Playwright's launch(proxy=...) form."""
    u = urlsplit(proxy)
    scheme = "socks5" if u.scheme == "socks5h" else u.scheme
    out = {"server": f"{scheme}://{u.netloc.rsplit('@', 1)[-1]}"}
    if u.username:
        if scheme.startswith("socks"):
            if not from_tor:      # for Tor the name only picks a circuit, so it can be dropped
                raise RuntimeError("browsers cannot log in to a SOCKS proxy; use an http proxy")
        else:
            out.update(username=unquote(u.username), password=unquote(u.password or ""))
    return out


def install_browser(python: Path, engine: str, browser: str, browsers_dir: str, timeout: int) -> None:
    if (str(python), browser) in _installed_browsers:
        return
    if not (browser == "chrome" and shutil.which("google-chrome")):   # already there on GitHub runners
        env = {k: os.environ[k] for k in SAFE_PARENT_ENV if k in os.environ}
        env["PLAYWRIGHT_BROWSERS_PATH"] = browsers_dir
        deps = ["--with-deps"] if os.environ.get("KRAWLR_BROWSER_DEPS") == "1" else []   # system libs, needs sudo
        subprocess.run([str(python), "-m", engine, "install", *deps, browser], env=env, check=True,
                       capture_output=True, text=True, timeout=timeout)
    _installed_browsers.add((str(python), browser))


def prepare_browser(cfg: Config, task: dict[str, Any], env: dict[str, str], workdir: Path, timeout: int) -> list[str]:
    """Install what the browser task needs and return the command that runs it."""
    opts = task.get("browser") or {}
    engine = opts.get("engine") or "patchright"
    browser = opts.get("browser") or "chromium"
    headless = opts.get("headless", True)
    if engine not in ("playwright", "patchright") or browser not in ("chromium", "chrome", "firefox", "webkit"):
        raise RuntimeError(f"unsupported browser setup {engine}/{browser}")

    reqs = list(task.get("requirements") or [])
    if not any(re.split(r"[\s\[<>=!~;@]", r.strip(), maxsplit=1)[0].lower() == engine for r in reqs):
        reqs.append(engine)
    if task.get("use_tor"):
        reqs.append("PySocks")
    python = ensure_venv(cfg, reqs)

    browsers_dir = os.environ.get("PLAYWRIGHT_BROWSERS_PATH") or str(cfg.cache_dir.resolve() / "browsers")
    install_browser(python, engine, browser, browsers_dir, timeout)

    env.update(PLAYWRIGHT_BROWSERS_PATH=browsers_dir, KRAWLR_BROWSER_ENGINE=engine, KRAWLR_BROWSER=browser,
               KRAWLR_HEADLESS="1" if headless else "0")
    if env.get("HTTPS_PROXY"):
        env["KRAWLR_BROWSER_PROXY"] = json.dumps(browser_proxy(env["HTTPS_PROXY"], bool(task.get("use_tor"))))
        if task.get("use_home_egress") or task.get("use_tor"):
            env["KRAWLR_BROWSER_PROXY_FORCE"] = "1"
    (workdir / "task.py").write_text(task["code"])
    (workdir / "krawlr_browser.py").write_text(BROWSER_BOOTSTRAP)
    cmd = [str(python), str(workdir / "krawlr_browser.py")]
    if not headless:
        if os.environ.get("DISPLAY"):      # a real or already running virtual display
            env.update({k: os.environ[k] for k in ("DISPLAY", "XAUTHORITY") if k in os.environ})
        elif shutil.which("xvfb-run"):
            cmd = ["xvfb-run", "-a", *cmd]
        else:
            raise RuntimeError("headed browser tasks need a display: install xvfb on this worker")
    return cmd


def run_process(cmd: list[str], env: dict[str, str], cwd: Path, timeout: int) -> tuple[int | None, str, str, bool]:
    proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                            errors="replace", start_new_session=True)
    try:
        out, err = proc.communicate(timeout=timeout)
        return proc.returncode, out, err, False
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        out, err = proc.communicate()
        return None, out or "", err or "", True


def parse_output(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"records": []}
    raw = path.read_text(errors="replace").strip()
    if not raw:
        return {"records": []}
    data = json.loads(raw)
    if isinstance(data, list):
        return {"records": data}
    if isinstance(data, dict):
        recs = data.get("records", [])
        if not isinstance(recs, list):
            raise ValueError("'records' must be a list")
        return data
    raise ValueError("output must be a JSON list or object")


def build_curl(code: str, workdir: Path) -> list[str]:
    text = re.sub(r"\\\r?\n", " ", code.strip())  # join shell line continuations
    args = shlex.split(text)
    if not args or args[0] != "curl":
        raise ValueError("cURL payload must start with 'curl'")
    for a in args[1:]:
        flag = a.split("=", 1)[0]
        if flag in FORBIDDEN_CURL_FLAGS:
            raise ValueError(f"curl flag {flag} is managed by the runner and not allowed")
    return ["curl", "-sS", "-L", "--compressed", "-o", str(workdir / "body"), "-D", str(workdir / "headers"),
            "-w", "%{http_code} %{url_effective} %{content_type}", *args[1:]]


def parse_curl_result(stdout: str, workdir: Path) -> dict[str, Any]:
    parts = stdout.strip().split(" ", 2)
    status = int(parts[0]) if parts and parts[0].isdigit() else None
    url = parts[1] if len(parts) > 1 else None
    ctype = parts[2] if len(parts) > 2 else ""
    retry_after = None
    headers_file = workdir / "headers"
    if headers_file.exists():
        for line in headers_file.read_text(errors="replace").splitlines():
            if line.lower().startswith("retry-after:"):
                v = line.split(":", 1)[1].strip()
                retry_after = int(v) if v.isdigit() else None
    body_path = workdir / "body"
    body = body_path.read_bytes() if body_path.exists() else b""
    record: dict[str, Any] = {"url": url, "status_code": status, "content_type": ctype, "size": len(body),
                              "sha256": hashlib.sha256(body).hexdigest(), "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    if len(body) <= INLINE_BODY_LIMIT:
        try:
            record["body"] = body.decode("utf-8")
        except UnicodeDecodeError:
            shutil.copy(body_path, workdir / "blobs" / "body.bin")
            record["body_blob"] = "body.bin"
    else:
        ext = ".html" if "html" in ctype else ".json" if "json" in ctype else ".bin"
        shutil.copy(body_path, workdir / "blobs" / f"body{ext}")
        record["body_blob"] = f"body{ext}"
    return {"records": [record], "http_status": status, "retry_after_seconds": retry_after}


def execute(cfg: Config, job: dict[str, Any]) -> dict[str, Any]:
    """Run one job's payload. Returns the submit payload fields (minus token/submission id)."""
    task = job["task"]
    workdir = Path(tempfile.mkdtemp(prefix="krawlr-job-", dir=os.environ.get("KRAWLR_WORK_DIR") or None))
    for sub in ("blobs", "home", "tmp"):
        (workdir / sub).mkdir()
    started = time.monotonic()
    result: dict[str, Any] = {"status": "failure", "records": [], "stdout": "", "stderr": "", "error": None,
                              "http_status": None, "retry_after_seconds": None, "exit_code": None}
    try:
        env = task_env(cfg, job, workdir)
        timeout = int(task.get("timeout_seconds", 600))
        if task["task_type"] == "python":
            reqs = list(task.get("requirements") or [])
            if task.get("use_tor") and not any(r.lower().startswith("pysocks") for r in reqs):
                reqs.append("PySocks")        # lets requests use the socks5h:// proxy from the environment
            python = ensure_venv(cfg, reqs)
            script = workdir / "task.py"
            script.write_text(task["code"])
            remaining = max(5, timeout - int(time.monotonic() - started))
            code, out, err, timed_out = run_process([str(python), str(script)], env, workdir, remaining)
        elif task["task_type"] == "browser":
            cmd = prepare_browser(cfg, task, env, workdir, timeout)
            remaining = max(5, timeout - int(time.monotonic() - started))
            code, out, err, timed_out = run_process(cmd, env, workdir, remaining)
        elif task["task_type"] == "curl":
            if not shutil.which("curl"):
                raise RuntimeError("curl is not installed on this worker")
            code, out, err, timed_out = run_process(build_curl(task["code"], workdir), env, workdir, timeout)
        else:
            raise RuntimeError(f"unsupported task type {task['task_type']}")

        result.update(stdout=tail(out), stderr=tail(err), exit_code=code)
        if timed_out:
            result["error"] = f"timed out after {timeout}s"
        elif task["task_type"] == "curl":
            parsed = parse_curl_result(out, workdir)
            result.update(stdout="", records=parsed["records"], http_status=parsed["http_status"],
                          retry_after_seconds=parsed["retry_after_seconds"])
            if code == 0 and parsed["http_status"] and parsed["http_status"] < 400:
                result["status"] = "success"
            else:
                result["error"] = f"curl exit {code}, HTTP {parsed['http_status']}"
        else:
            try:
                parsed = parse_output(workdir / "output.json")
            except (ValueError, json.JSONDecodeError) as exc:
                parsed = {"records": [], "status": "failure", "error": f"invalid output.json: {exc}"}
            result["records"] = parsed.get("records", [])
            result["http_status"] = parsed.get("http_status")
            result["retry_after_seconds"] = parsed.get("retry_after_seconds")
            if code != 0:
                result["error"] = parsed.get("error") or f"exit code {code}"
                if code == EX_TEMPFAIL and not result["http_status"]:
                    result["http_status"] = 429
            elif parsed.get("status") == "failure":
                result["error"] = parsed.get("error") or "task reported failure"
            else:
                result["status"] = "success"
    except subprocess.CalledProcessError as exc:
        result["error"] = f"dependency install failed: {tail(exc.stderr or '', 4000)}"
    except Exception as exc:  # noqa: BLE001 - report every runner-side failure to the control plane
        result["error"] = f"{exc.__class__.__name__}: {exc}"
    result["duration_ms"] = int((time.monotonic() - started) * 1000)
    result["_workdir"] = str(workdir)
    return result


# ---------------------------------------------------------------------------- home egress
def open_egress(info: dict[str, Any]) -> Any:
    from egress_bridge import EgressBridge     # imported lazily: only home-egress workers need `websockets`
    return EgressBridge(info["url"], info["session_id"], info["token"], log=log).start()


# ---------------------------------------------------------------------------- main loop
class Runner:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.api = Api(cfg)
        self.stopping = False
        self.started = time.monotonic()
        signal.signal(signal.SIGTERM, self._stop)
        signal.signal(signal.SIGINT, self._stop)

    def _stop(self, *_: Any) -> None:
        if self.stopping:
            sys.exit(1)
        log("shutdown requested: finishing current job, then exiting (signal again to force)")
        self.stopping = True

    def remaining(self) -> int | None:
        if not self.cfg.max_runtime:
            return None
        return int(self.cfg.max_runtime - (time.monotonic() - self.started))

    def handle(self, job: dict[str, Any]) -> str:
        jid = job["job_id"]
        name = f" task={job['task']['name']}" if self.cfg.verbose else ""
        log(f"job {jid} attempt={job['attempt']} type={job['task']['task_type']}{name}")
        hb = Heartbeat(self.api, job["job_token"], job.get("heartbeat_interval_seconds", 30))
        hb.start()
        bridge = None
        try:
            if job.get("egress"):
                try:
                    bridge = open_egress(job["egress"])
                    job["_egress_proxy"] = bridge.proxy_url
                except Exception as exc:  # noqa: BLE001 - the task then fails closed in task_env
                    log(f"job {jid}: could not open home egress ({exc.__class__.__name__}: {exc})")
            res = execute(self.cfg, job)
        except BaseException:
            hb.stop.set()
            raise
        finally:
            if bridge:
                bridge.stop()        # close the tunnel before reporting; the gateway also ends it on submit
                job.pop("_egress_proxy", None)
                log(f"job {jid}: home egress closed ({bridge.streams} streams, {bridge.refusals} refused)")
            job.pop("egress", None)
        workdir = Path(res.pop("_workdir"))
        try:
            if hb.lost:
                log(f"job {jid}: lease was lost during execution; discarding result")
                return "lost"
            blob_ids = []
            if res["status"] == "success":
                for f in sorted((workdir / "blobs").rglob("*")):
                    if f.is_file():
                        bid = self.api.upload_blob(job["job_token"], f)
                        if bid:
                            blob_ids.append(bid)
            payload = {"job_token": job["job_token"], "submission_id": secrets.token_hex(16), "blob_ids": blob_ids, **res}
            ack = self.api.submit(payload)
            outcome = (ack or {}).get("outcome", "submit_failed")
            extra = ""
            if ack and outcome == "completed":
                extra = f" inserted={ack.get('inserted', 0)} updated={ack.get('updated', 0)} skipped={ack.get('skipped', 0)}"
            elif ack and ack.get("retry_in_seconds") is not None:
                extra = f" retry_in={ack['retry_in_seconds']}s"
            http = f" http={res['http_status']}" if res.get("http_status") else ""
            log(f"job {jid} -> {res['status']}{http} {outcome}{extra} ({res['duration_ms']} ms)")
            if self.cfg.verbose:
                if res.get("error"):
                    log(f"  error: {res['error']}")
                if res["stdout"]:
                    print(res["stdout"])
                if res["stderr"]:
                    print(res["stderr"], file=sys.stderr)
            return outcome
        finally:
            hb.stop.set()            # only now: uploading a large result can outlast the lease
            shutil.rmtree(workdir, ignore_errors=True)

    def loop(self) -> int:
        log(f"worker {self.cfg.worker_id} ({self.cfg.worker_type}) -> {self.cfg.api_url}"
            + (" via proxy" if self.cfg.proxy else "") + (" +tor" if self.cfg.tor_proxy else "")
            + (" +home-egress" if self.cfg.home_egress else ""))
        done = 0
        idle_since = time.monotonic()
        backoff = self.cfg.poll_interval
        idle_wait = self.cfg.poll_interval
        while not self.stopping:
            rem = self.remaining()
            if rem is not None and rem < 30:
                log("runtime budget exhausted; exiting gracefully")
                break
            try:
                job = self.api.lease(max_timeout=(rem - 30) if rem is not None else None)
                backoff = self.cfg.poll_interval
            except requests.RequestException as exc:
                log(f"control plane unreachable ({exc.__class__.__name__}); retrying in {backoff}s")
                job = None
                time.sleep(backoff)
                backoff = min(backoff * 2, 300)
                continue
            if job:
                self.handle(job)
                done += 1
                idle_since = time.monotonic()
                idle_wait = self.cfg.poll_interval
                if self.cfg.once or (self.cfg.max_jobs and done >= self.cfg.max_jobs):
                    break
                continue
            if self.cfg.once:
                log("no job available")
                break
            if self.cfg.idle_exit and time.monotonic() - idle_since >= self.cfg.idle_exit:
                log(f"idle for {self.cfg.idle_exit}s; exiting")
                break
            for _ in range(idle_wait):
                if self.stopping:
                    break
                time.sleep(1)
            idle_wait = min(idle_wait * 2, self.cfg.poll_max_interval)
        log(f"processed {done} job(s)")
        return 0


def test_task(cfg: Config, task_id: str) -> int:
    """Local dev: fetch a task with a dev token, run it here, print the result. Nothing is submitted."""
    task = Api(cfg).dev_task(task_id)
    job = {"job_id": "local-test", "app_id": task["app_id"], "attempt": 1, "task": task}
    res = execute(cfg, job)
    shutil.rmtree(res.pop("_workdir"), ignore_errors=True)
    print(json.dumps(res, indent=2, default=str))
    return 0 if res["status"] == "success" else 1


def main() -> int:
    p = argparse.ArgumentParser(description="Krawlr worker node")
    p.add_argument("--api-url")
    p.add_argument("--worker-id")
    p.add_argument("--worker-type")
    p.add_argument("--once", action="store_true", help="lease at most one job, then exit")
    p.add_argument("--max-jobs", type=int)
    p.add_argument("--max-runtime", type=int, help="seconds; stop leasing before this budget runs out")
    p.add_argument("--idle-exit", type=int, help="exit after N seconds without jobs")
    p.add_argument("--poll-interval", type=int)
    p.add_argument("--verbose", action="store_true", help="print task names and task output (avoid on public CI)")
    p.add_argument("--test-task", metavar="TASK_ID", help="run a task locally with KRAWLR_DEV_TOKEN, without submitting")
    args = p.parse_args()
    cfg = Config(args)
    if args.test_task:
        return test_task(cfg, args.test_task)
    return Runner(cfg).loop()


if __name__ == "__main__":
    sys.exit(main())
