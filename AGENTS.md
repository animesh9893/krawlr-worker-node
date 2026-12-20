# Krawlr worker node: notes for agents

Read this first, then README.md. The control plane is the sibling repo `../krawlr-control-plane`.

## What it is

`runner.py` is the whole worker: it polls `POST /api/v1/worker/lease`, runs the job in a temp dir (Python in a cached
venv, cURL, or a Playwright/Patchright browser script), uploads blobs and submits records. It runs in Docker on the
home machine (`docker-compose.yml`, with Tor) and on GitHub Actions (`.github/workflows/worker.yml`).

## Files

- `runner.py`: config (env `KRAWLR_*`), lease/submit, `task_env` (what the task sees, proxy choice), browser support
  (`BROWSER_BOOTSTRAP` patches `BrowserType.launch*` so every launch gets the task's proxy), home egress hookup
  (`open_egress`, bridge started and stopped around each job in `handle`).
- `egress_bridge.py`: home egress bridge. A loopback HTTP proxy (`127.0.0.1`, random Basic-auth password) that turns
  each CONNECT / absolute-URI request into one signed WebSocket to the control plane's gateway. Holds the session
  token; never logs destinations.
- `.github/workflows/worker.yml`: bounded or loop mode; sets `KRAWLR_SUPPORTS=python,curl,browser` and
  `KRAWLR_HOME_EGRESS=1`.
- `examples/`: sample task payloads.

## Version contract

`VERSION` in `runner.py` is sent on every lease and the control plane filters jobs by it:
1.1.0 job params / Tor, 1.2.0 browser tasks and per-task proxy, 1.3.0 home egress (needs a per-worker key and
`KRAWLR_HOME_EGRESS=1`), 1.3.1 forced browser proxy for egress/Tor tasks, WebRTC leak guard, `KRAWLR_PROXY_URL`,
multi-address gateway dialing, 1.3.2 WebRTC guard as a page init script (Chrome stable and WebKit ignored the
launch flags). 1.3.3 keeps renewing the lease until the result is uploaded. Bump it with any behaviour change and add a matching floor on the control plane if
old workers must not get the job.

## Rules that matter

- Fail closed: a `use_home_egress` or `use_tor` task must never run without its tunnel.
- Test what a website sees, not what `page.evaluate` sees: Patchright evaluates in an isolated world, so a probe
  there misses main-world patches. Serve a probe page with `page.route` and read its result from the DOM.
- Logs of the GitHub repo are public: no task names, destinations, output or secrets unless `--verbose`.
- The control-plane HTTP session has `trust_env=False`, so task proxies never carry control-plane calls.
- `websockets` is pinned to 15.0.1 (sync client API).
- Forks run their own `main`. After a release the fork `proj-berry/krawlr-worker-node` (the always-on worker) must be
  synced on GitHub, or its runners keep announcing the old version.

## Testing

- Unit-level: `python -m py_compile runner.py egress_bridge.py`.
- Egress end to end: the control plane's `tests/egress_test.py` imports `egress_bridge.py` (throwaway stack).
- Against the live control plane from this machine: run `runner.py --once --verbose` in a container with a temporary
  per-worker key and `KRAWLR_HOME_EGRESS=1`; the `jobumble-backend` image already has Chrome, so browser tasks with
  `browser: chrome` need no browser download. Revoke the temporary key afterwards.
