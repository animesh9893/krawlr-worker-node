# Krawlr Worker Node

A generic, stateless runner for the [Krawlr control plane](../krawlr-control-plane). This repo
contains **no target URLs, no scraping logic and no database credentials**. A worker:

1. leases the highest-priority runnable job (`POST /api/v1/workers/lease`)
2. runs its Python or cURL payload in a throwaway temp directory, using a virtualenv cached per
   requirements set and enforcing the task's timeout
3. sends heartbeats while the payload runs, so the control plane knows it's alive
4. uploads any blobs, then submits the results with an idempotent `submission_id`, retrying
   through network blips
5. deletes the temp directory and repeats

Task stdout and stderr go **only** to the control plane's private execution logs, so public CI
logs show nothing but job IDs and outcomes.

## Where to run workers

| Option | Good for | Notes |
|---|---|---|
| **VPS + Docker** (recommended) | Continuous throughput | `docker compose up -d --scale worker=3`. Several small VPSes in different regions give real IP diversity. |
| **Always-on worker on your own machine** | 24/7 queue draining, plus Tor | `docker compose up -d --build` starts a worker **and** a Tor proxy. See [Always-on worker and Tor](#always-on-worker-and-tor). |
| **VPS + egress proxy** | Sites that rate-limit per IP | Set `KRAWLR_PROXY` to a residential or datacenter proxy. It only applies to task traffic, never to control-plane calls. |
| **GitHub Actions** | Low-volume scheduled jobs | Bounded runs (default 25 min), in a repo you own. See below. |
| **Your laptop** | Developing and debugging tasks | Uses a Local Dev Token from the portal. |

The best defence against `429`s is pacing, not more IPs. Set a **target domain** and **min gap**
on each task in the portal. The control plane then spaces out leases for that domain and backs
off automatically when the domain returns `429` or `Retry-After`.

## Quick start (Docker on a VPS)

```bash
git clone <this repo> && cd krawlr-worker-node
cp .env.example .env    # set KRAWLR_API_URL and KRAWLR_WORKER_KEY (Portal → Workers → New worker key)
docker compose up -d --build --scale worker=2
docker compose logs -f
```

To run without Docker, use `deploy/krawlr-worker.service` (systemd). The setup steps are in the
comments at the top of that file.

## Always-on worker and Tor

`docker-compose.yml` runs two services:

| Service | What it is |
|---|---|
| `worker` | The runner, with `restart: unless-stopped`. It polls the control plane all day, backing off to one poll every `KRAWLR_POLL_MAX_INTERVAL` seconds (30 by default) while the queue is empty, and starts a job the moment one appears. New pipelines need nothing here: add a task in the portal and this worker picks it up. |
| `tor` (`krawlr-tor`) | A Tor SOCKS5 proxy built from `tor/` (same recipe as Jobumble's `job-pipeline-tor`). It publishes **no host port**: only workers on the compose network reach it at `socks5h://tor:9050`. |

```bash
cp .env.example .env     # set KRAWLR_API_URL and KRAWLR_WORKER_KEY (Portal -> Workers -> New worker key, type "docker")
docker compose up -d --build
docker compose logs -f worker      # "worker <id> (docker) -> https://api.krawlr.xyz +tor"
```

To make it run after a reboot, keep the Docker service enabled (`sudo systemctl enable docker`). The
`restart: unless-stopped` policy then brings both containers back. Run `docker compose up -d --scale worker=3`
for more parallel jobs; every replica shares the one Tor container.

### Use Tor (per task)

In the portal's task editor, **Priority & limits -> Network -> Use Tor** (API field `use_tor`).

- **On:** only workers started with `KRAWLR_TOR_PROXY` can lease the task. The worker points the payload's
  `HTTP_PROXY`, `HTTPS_PROXY` and `ALL_PROXY` at Tor, so `requests` and `curl` go out through it with remote DNS
  (`socks5h`). The runner adds `PySocks` to the task's virtualenv automatically. Other HTTP libraries need their own
  SOCKS support (for example `httpx[socks]`).
- **Off (default):** the task runs on any worker, with `KRAWLR_PROXY` if one is set, or direct.
- **Queueing, priority, retries, backoff, per-domain pacing and 429 cooldowns work exactly the same.** The only
  difference is who may lease the job. If no Tor worker is online, a Tor task stays `pending` and non-Tor tasks keep
  flowing past it. It runs as soon as a Tor worker polls.
- **Each attempt gets its own Tor circuit.** The runner logs in to the proxy with a name made from the job id and
  attempt number, and Tor gives each name its own circuit. A retry therefore leaves a blocked exit IP behind and
  gets a fresh one.
- GitHub Actions workers have no `KRAWLR_TOR_PROXY`, so they never take Tor tasks. Only workers that can reach a Tor
  proxy (like the compose stack above) do.
- Tor exit IPs are public and some sites block them, and Tor is slower than a direct connection. Turn it on only for
  hosts that need it (Jobumble uses it for Lever only).

Check it works without the portal:

```bash
docker exec krawlr-tor curl -s --socks5-hostname 127.0.0.1:9050 https://check.torproject.org/api/ip   # {"IsTor":true,...}
```

## GitHub Actions

By default GitHub Actions is **bounded**: a run is limited to 25 minutes, exits after 5 idle minutes, and starts only when you
press **Run workflow** or when the 30-minute schedule fires (the schedule runs only if the repo variable
`KRAWLR_CRON_ENABLED=true` is set, otherwise the run shows as "skipped"). GitHub does not guarantee the exact start time.

### Loop mode (a worker connected all day)

Set the repository variable **`KRAWLR_LOOP_ENABLED=true`** (Settings -> Secrets and variables -> Actions -> Variables) and start
the workflow once. Then:

- each run stays up for **5.5 hours** whether or not there is work. While the queue is empty it polls every 10-30 s, and it
  leases a job the moment one appears (jobs whose timeout fits the remaining time);
- its **last step starts the next run**, so one worker is connected around the clock. The `concurrency` group keeps one run
  active and at most one waiting, so workers never pile up;
- **a run that ends in an error does not start the next one**, so a bad key or a broken release can never become a tight loop.
  The 30-minute schedule is the watchdog: with loop mode on it runs even without `KRAWLR_CRON_ENABLED`, and starts a run if none
  is active;
- **kill switch:** set `KRAWLR_LOOP_ENABLED` to anything but `true` (or delete it). The chain ends when the current run ends
  (at most 5.5 hours); cancel the running run in the Actions tab to stop it now;
- a one-off long run without chaining: **Run workflow** with the `loop` box ticked.

Things to know before leaving it on:

- GitHub's Actions terms still apply, and an always-on loop is the kind of use they restrict most. Public repositories do not
  use up the free minutes, but check the terms for your account. The Docker worker (above) is the supported way to be always on.
- Each run is a separate workflow run with its own log; the runner prints only job ids and outcomes, so a public repo's logs show
  nothing about the data. A run also holds a hosted runner for its whole 5.5 hours.
- The workflow needs `actions: write` for its last step. It is declared in the file; an organisation policy that forces read-only
  workflow tokens would stop the chain (the watchdog then restarts it every 30 minutes).

### Setup

1. Create a worker key in the portal with type `github-actions`.
2. In the repo settings, add:
   - the secret `KRAWLR_WORKER_KEY`
   - optionally, the secret `KRAWLR_PROXY`
   - the variable `KRAWLR_API_URL` (for example `https://api.krawlr.xyz`)
3. Start it from **Actions → krawlr-worker → Run workflow**. To also run it on the 30-minute
   schedule, set the repo variable `KRAWLR_CRON_ENABLED=true`.

### Running from a fork

This repo is public and contains no secrets, so another account can fork it and run the
same workflow:

1. Fork the repo.
2. In the fork, open the **Actions** tab and click **I understand my workflows, go ahead and
   enable them**. GitHub disables workflows on forks until you do this.
3. In the portal, create a **separate worker key** for this fork (type `github-actions`). Add it
   to the fork as the secret `KRAWLR_WORKER_KEY`, and set the variable `KRAWLR_API_URL`.
4. Start a run from **Actions → krawlr-worker → Run workflow**. To also run on the schedule, set
   the variable `KRAWLR_CRON_ENABLED=true`. GitHub may only run a fork's schedule after the fork's
   workflows are enabled.

Each fork shows up in the portal as `gha-<owner>-<run_id>`, under its own key, so you can revoke
one fork without affecting the others.

**Keep forks in sync.** A fork runs the code of its own `main`, not this repo's. After a worker release, open the fork on
GitHub and press **Sync fork** (or run `gh repo sync <owner>/krawlr-worker-node` with an account that can push to it). In
loop mode the next run in the chain picks it up; cancel the running run to switch sooner. The always-on worker in use
today runs from the fork `proj-berry/krawlr-worker-node`. If the variable or secret is missing, the run fails at once
with a clear error.

Notes:

- Without loop mode every run is bounded (25 min by default) and nothing re-triggers itself; loop mode is the only thing that chains runs.
- Logs of a public repo are public. Keep `KRAWLR_VERBOSE` off. Task output goes only to the
  control plane.
- GitHub's Actions terms still apply to every account that runs this. Make sure your use is
  covered before running it at volume. For continuous scraping, the VPS option is cheaper and
  more reliable.

## Browser tasks (Playwright / Patchright)

In the portal pick the task type **Browser**, then the engine, browser and headless/headed. The code is an ordinary
Python Playwright script; it reports results the same way as a Python task. The engine package is installed by the
worker, so requirements only need your other libraries (add `patchright==X.Y.Z` there to pin a version).

- **Who runs them:** only workers with `browser` in `KRAWLR_SUPPORTS`. The GitHub Actions workflow has it; the Docker
  worker does not, so browser jobs go out through GitHub's IPs.
- **Network:** leave **Proxy URL** empty to use the worker's own IP (or its `KRAWLR_PROXY`), or enter
  `http://user:password@host:port`. The task's proxy wins. It is applied to every `launch()` and
  `launch_persistent_context()` that does not pass its own `proxy`, and set as `HTTP_PROXY`/`HTTPS_PROXY` for other
  libraries. For home-egress and Tor tasks the proxy is forced instead (see Home egress). It does **not** cover
  `connect_over_cdp` or `playwright.request` contexts on ordinary tasks.
- **SOCKS:** browsers cannot send a SOCKS password; use an HTTP proxy when the proxy needs a login.
- **Time:** the first job on a fresh runner also installs the browser, so keep the task timeout at a few minutes or more.
- **Upgrade order:** update the control plane before the workers. An older control plane rejects a worker that
  announces `browser`.

## Home egress

A task with **Use home egress** sends its traffic out through the control plane machine's own connection instead of
the worker's IP. Only runners 1.3.0+ with a per-worker key and `KRAWLR_HOME_EGRESS=1` lease these tasks (the GitHub
workflow sets it; the control plane decides whether any are handed out, and it is off until you turn it on in the portal).

- For each such job the lease includes a short-lived session. `egress_bridge.py` starts a proxy on `127.0.0.1` with a
  random password, and the task gets it as `HTTP(S)_PROXY`, `ALL_PROXY`, `KRAWLR_PROXY_URL` and as the browser's launch
  proxy, plus `KRAWLR_HOME_EGRESS=1`. Every connection becomes a signed WebSocket to the gateway (`egress.krawlr.xyz`).
  The session secret stays inside the runner process. **Nothing has to be configured in the task**: the session, the
  proxy and its password are created per job and thrown away when it ends.
- **Fail closed.** If the session cannot be opened the job fails. It never falls back to the worker's own IP or `KRAWLR_PROXY`.
- The bridge is stopped as soon as the task ends, and the control plane closes the session when the result is submitted.
- Logs show only `home egress closed (N streams, M refused)`, refusal reasons and gateway connection errors, never
  destinations.
- The gateway hostname has several Cloudflare addresses and one can be unreachable from a given network. The bridge
  tries each with a 4 s timeout and keeps using the one that answered.
- Needs `websockets` (in `requirements.txt`). See the control plane README for the security model.

**What works in the task, unchanged.** Verified on GitHub Actions (2026-12-10): `requests` (https and plain http),
Playwright Chromium / Firefox / WebKit, Patchright Chromium and Patchright + Chrome all left through the home IP, also
when the script passed `--no-proxy-server`. WebRTC exposure is checked the way a website sees it (the page's own
script, not `page.evaluate`, which Patchright runs in an isolated world): 1.3.1 still leaked it in Chrome stable and
WebKit, 1.3.2 closes that.

| In the task | Through home egress? |
|---|---|
| `requests`, `httpx`, `urllib`, `pip`-style clients that read `HTTPS_PROXY` | yes, automatically |
| `aiohttp` | only with `ClientSession(trust_env=True)` or `proxy=os.environ["KRAWLR_PROXY_URL"]` |
| Playwright / Patchright `launch()` and `launch_persistent_context()` (sync and async, Chromium, Chrome, Firefox, WebKit) | yes, forced: a `proxy=` argument, `--proxy-server` / `--no-proxy-server` flags and Firefox `network.proxy.*` prefs from the script are replaced |
| `browser.new_context(proxy=...)` / `new_page(proxy=...)` | the `proxy` argument is dropped, so the forced proxy stays |
| WebRTC in the browser | cannot reveal the runner's IP: every page gets a script that gives `RTCPeerConnection` no STUN/TURN servers and relay-only mode (1.3.2; needed for Chrome stable and WebKit), plus Chromium `--force-webrtc-ip-handling-policy=disable_non_proxied_udp` and Firefox `media.peerconnection.ice.proxy_only`. Applies to every task with a proxy |
| `connect()` / `connect_over_cdp()` to a remote browser | refused: a remote browser would not use this proxy |
| Raw sockets, UDP, DNS lookups made by the script itself | not proxied. Use HTTP(S) clients |

Use Tor tasks get the same forcing for browsers.

## Local development

```bash
pip install -r requirements.txt
export KRAWLR_API_URL=https://api.krawlr.xyz
export KRAWLR_DEV_TOKEN='<token from Portal → Local Dev Token>'

python runner.py --test-task <task_id> --verbose       # run one task here; nothing is submitted
KRAWLR_WORKER_TYPE=local python runner.py --verbose    # act as a worker for the real queue
```

## Configuration

Every setting is an environment variable (see `.env.example`). Most can also be passed as flags.

| Variable | Flag | Default | |
|---|---|---|---|
| `KRAWLR_API_URL` | `--api-url` | (required) | Control-plane base URL |
| `KRAWLR_WORKER_KEY` | | | Per-worker key (or `KRAWLR_DEV_TOKEN` for local use) |
| `KRAWLR_WORKER_TYPE` | `--worker-type` | `generic` | Grouping label in analytics |
| `KRAWLR_WORKER_ID` | `--worker-id` | `<type>-<host>-<rand>` | |
| `KRAWLR_PROXY` | | | Egress proxy for task traffic only |
| `KRAWLR_HOME_EGRESS` | | `0` | `1` = may lease "Use home egress" tasks (needs a per-worker key). The Actions workflow sets it |
| `KRAWLR_TOR_PROXY` | | | Tor SOCKS proxy (`socks5h://tor:9050`). Makes this worker advertise Tor and run `use_tor` tasks through it. Set by `docker-compose.yml` |
| `KRAWLR_POLL_INTERVAL` | `--poll-interval` | `10` | Seconds between polls when the queue is empty |
| `KRAWLR_MAX_RUNTIME` | `--max-runtime` | `0` (∞) | Stop leasing before this budget runs out. Only jobs whose timeout fits are leased |
| `KRAWLR_MAX_JOBS` | `--max-jobs` | `0` (∞) | |
| `KRAWLR_IDLE_EXIT` | `--idle-exit` | `0` (never) | Exit after N idle seconds |
| `KRAWLR_SUPPORTS` | | `python,curl` | Task types this worker accepts |
| `KRAWLR_CACHE_DIR` | | `~/.cache/krawlr` | Virtualenv cache (keeps the 10 most recent) |
| `KRAWLR_VERBOSE` | `--verbose` | off | Print task names and output locally. Keep off on public CI |
| | `--once` | | Lease at most one job, then exit |

On SIGTERM or SIGINT the worker finishes its current job, then exits. Send the signal a second
time to force it.

## Task contract

**Python tasks** get the task's env vars plus:

- `KRAWLR_OUTPUT`: write a JSON list of records here, or an object
  `{"records": [...], "http_status": 200, "retry_after_seconds": null, "status": "success", "error": null}`
- `KRAWLR_BLOB_DIR`: every file written here is uploaded to the app's blob store
- `KRAWLR_JOB_ID`, `KRAWLR_APP_ID` and `KRAWLR_ATTEMPT`
- `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `KRAWLR_PROXY_URL` when the task has a proxy (its own proxy URL, the
  worker's `KRAWLR_PROXY`, Tor or home egress). `NO_PROXY` is always removed
- `KRAWLR_HOME_EGRESS=1` on home-egress tasks

Exit code `0` means success, `75` means rate limited (treated as a 429), and anything else is a
failure. Return `http_status: 429` with `retry_after_seconds` to trigger a domain cooldown.

**cURL tasks** are a single `curl ...` command. The runner manages `-o`, `-w` and `-D`, so those
flags aren't allowed in the payload. The resulting record contains the URL, status code, content
type, size, SHA-256 and body. Bodies over 256 KB, or binary bodies, are uploaded as blobs instead.

See `examples/` for working payloads. `examples/moneycontrol_news.py` is a full example:
Moneycontrol headlines from Google News RSS, standard library only. Run it with `--validate` to
check the source (HTTP status, feed shape, required fields, duplicates) before adding it as a
task. Use `guid` as the app's unique key.

## Job parameters

A task fed by a **feeder** (see the control plane README) runs once per work unit, and the unit's parameters arrive as
environment variables, after the task's own `env_vars`, for example `BOARDS=acme,foo`. Names starting with `KRAWLR_` are
reserved and can never be overridden. Workers report their `VERSION` (1.1.0 added params); the control plane does not
hand param jobs to older workers.

## Feeding Jobumble

`examples/jobumble_feed.py` is the payload behind the `jobumble-feed` tasks. It stays thin on purpose: it fetches with
per-host pacing and returns the **raw** answers of the ATS APIs; Jobumble's receiver maps them with its own connector code,
so the result matches Jobumble's own scraper exactly.

| Environment | Meaning |
|---|---|
| `ATS` | `greenhouse`, `ashby` or `lever` |
| `KIND` | `boards` (scan boards) or `forms` (capture application forms) |
| `BOARDS` | comma separated board tokens (`KIND=boards`) |
| `JOBS` | comma separated `board_token:external_id` (`KIND=forms`) |

| Record `kind` | Fields |
|---|---|
| `job_raw` | `ats`, `board_token`, `raw` (one posting exactly as the board API returned it), `fp` (fingerprint of `raw`), `company_name` |
| `board` | `ats`, `board_token`, `open_ids` (every open id) or `error` (`not_found`, `rate_limited`). Sent last for each board; it closes jobs that disappeared and re-schedules the board in Jobumble |
| `form_raw` | `ats`, `board_token`, `external_id`, `raw` (Greenhouse: posting JSON with questions; Ashby: the `jobPosting` object; Lever: `{posting, apply_html}`), or `gone: true`, or `error` |

Every record has a `key` containing the fingerprint, so an unchanged listing is dropped by Krawlr's dedup and never delivered
twice. If most of a unit is rate limited the payload returns HTTP 429 with `retry_after_seconds`, which makes Krawlr back off
that domain. A unit is capped at 4,800 records (Krawlr cuts submissions at 5,000); boards that do not fit are left for the
next lease. The payload prints counts only, so public CI logs show nothing about the data.

The older record kinds `job`, `form` (already normalised by the scraper) are still accepted by Jobumble's receiver.

## GitHub node notes

The workflow runs the code of the repository (or fork) it lives in. A feeder task needs `runner.py` 1.1.0, so push the
worker changes to that repository before relying on GitHub nodes; until then they never lease param jobs. Tor tasks
(Lever) only run on workers with `KRAWLR_TOR_PROXY`, so GitHub nodes take the Greenhouse and Ashby tasks.

## Security notes

- The runner never passes its own credentials to tasks. Each task gets a minimal environment
  with its own `HOME` and `TMPDIR` inside the job's temp directory.
- Each `job_token` is scoped to a single job attempt. A leaked worker key can be revoked in the
  portal without affecting other workers.
- Tasks run as ordinary subprocesses, not in a sandbox. Only run task code your team wrote, and
  prefer disposable machines or containers for workers.
