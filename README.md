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

## GitHub Actions

`.github/workflows/worker.yml` runs a **bounded** worker. It drains the queue for at most N
minutes (default 25), exits after 5 idle minutes, and caches task virtualenvs between runs.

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
one fork without affecting the others. If the variable or secret is missing, the run fails at once
with a clear error.

Notes:

- Every run is bounded (25 min by default), and nothing re-triggers itself.
- Logs of a public repo are public. Keep `KRAWLR_VERBOSE` off. Task output goes only to the
  control plane.
- GitHub's Actions terms still apply to every account that runs this. Make sure your use is
  covered before running it at volume. For continuous scraping, the VPS option is cheaper and
  more reliable.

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
- `HTTP(S)_PROXY`, when the worker has a proxy configured

Exit code `0` means success, `75` means rate limited (treated as a 429), and anything else is a
failure. Return `http_status: 429` with `retry_after_seconds` to trigger a domain cooldown.

**cURL tasks** are a single `curl ...` command. The runner manages `-o`, `-w` and `-D`, so those
flags aren't allowed in the payload. The resulting record contains the URL, status code, content
type, size, SHA-256 and body. Bodies over 256 KB, or binary bodies, are uploaded as blobs instead.

See `examples/` for working payloads. `examples/moneycontrol_news.py` is a full example:
Moneycontrol headlines from Google News RSS, standard library only. Run it with `--validate` to
check the source (HTTP status, feed shape, required fields, duplicates) before adding it as a
task. Use `guid` as the app's unique key.

## Security notes

- The runner never passes its own credentials to tasks. Each task gets a minimal environment
  with its own `HOME` and `TMPDIR` inside the job's temp directory.
- Each `job_token` is scoped to a single job attempt. A leaked worker key can be revoked in the
  portal without affecting other workers.
- Tasks run as ordinary subprocesses, not in a sandbox. Only run task code your team wrote, and
  prefer disposable machines or containers for workers.
