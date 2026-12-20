# Krawlr payload for the Jobumble feed. Scans job boards or captures application forms and returns the *raw* answers of the
# ATS APIs; Jobumble's receiver maps them with its own connector code, so nothing here has to match Jobumble's data model.
#
# Environment (set by the feeder from Jobumble's work units, or by hand for a test):
#   ATS     greenhouse | ashby | lever
#   KIND    boards | forms
#   BOARDS  comma separated board tokens                    (KIND=boards)
#   JOBS    comma separated "board_token:external_id"       (KIND=forms)
#   UNIT    work unit id (only printed)
# Records: job_raw + one board per scanned board (KIND=boards), form_raw per job (KIND=forms).
# Prints counts only (public CI logs); task output goes to the control plane.
import hashlib
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import unquote

import requests

ATS = os.environ["ATS"]
KIND = os.environ.get("KIND", "boards")
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36 krawlr-feed"}
VIA_TOR = (os.environ.get("ALL_PROXY") or "").startswith("socks")
# requests per second per host, the same limits Jobumble's own scraper uses (higher when every job has its own Tor circuit)
RPS = {"boards-api.greenhouse.io": 4.0, "api.ashbyhq.com": 3.0, "jobs.ashbyhq.com": 3.0,
       "api.lever.co": 10.0 if VIA_TOR else 1.5, "api.eu.lever.co": 10.0 if VIA_TOR else 1.5,
       "jobs.lever.co": 10.0 if VIA_TOR else 1.5, "jobs.eu.lever.co": 10.0 if VIA_TOR else 1.5}
MAX_RECORDS = 4800            # Krawlr cuts a submission at 5,000 records; leave boards unscanned rather than lose records
THREADS = 8 if VIA_TOR else 1
ASHBY_JOB_QUERY = """
query ApiJobPosting($organizationHostedJobsPageName: String!, $jobPostingId: String!) {
  jobPosting(organizationHostedJobsPageName: $organizationHostedJobsPageName, jobPostingId: $jobPostingId) {
    id title descriptionHtml applicationDeadline
    applicationForm { sections { title descriptionHtml fieldEntries { ... on FormFieldEntry {
      isRequired descriptionHtml field } } } }
  }
}
"""

_slots: dict[str, float] = {}
_lock = threading.Lock()
stats = {"requests": 0, "429": 0, "errors": 0}


def pace(url: str) -> None:
    host = url.split("/")[2]
    gap = 1.0 / RPS.get(host, 2.0)
    with _lock:
        now = time.monotonic()
        slot = max(now, _slots.get(host, 0.0))
        _slots[host] = slot + gap
    if slot > now:
        time.sleep(slot - now)


def call(method: str, url: str, **kw):
    """One request with pacing and a few retries. Returns the response, or None when the host keeps failing."""
    last = None
    for attempt in range(3):
        pace(url)
        stats["requests"] += 1
        try:
            r = requests.request(method, url, headers=UA, timeout=45, **kw)
        except requests.RequestException as e:
            stats["errors"] += 1
            last = e
            time.sleep(2 ** attempt)
            continue
        if r.status_code == 429 or r.status_code >= 500:
            stats["429"] += r.status_code == 429
            last = r
            time.sleep(min(30, float(r.headers.get("Retry-After") or 0) or 3 * 2 ** attempt))
            continue
        return r
    return None if not isinstance(last, requests.Response) else last


def fp(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, default=str).encode()).hexdigest()[:32]


# ------------------------------------------------------------------ boards
def list_board(token: str):
    """-> (postings, open_ids) or (None, error)"""
    if ATS == "greenhouse":
        r = call("GET", f"https://boards-api.greenhouse.io/v1/boards/{token}/jobs?content=true")
        if r is None or r.status_code in (429,) or r.status_code >= 500:
            return None, "rate_limited"
        if r.status_code == 404:
            return None, "not_found"
        jobs = r.json().get("jobs", [])
        return jobs, [str(j["id"]) for j in jobs]
    if ATS == "ashby":
        r = call("GET", f"https://api.ashbyhq.com/posting-api/job-board/{token}?includeCompensation=true")
        if r is None or r.status_code == 429 or r.status_code >= 500:
            return None, "rate_limited"
        if r.status_code == 404:
            return None, "not_found"
        jobs = [j for j in (r.json().get("jobs") or []) if j.get("isListed", True)]
        return jobs, [j["id"] for j in jobs]
    r = None
    for host in ("api.lever.co", "api.eu.lever.co"):                         # global first, EU instance on a 404
        r = call("GET", f"https://{host}/v0/postings/{token}?mode=json")
        if r is not None and r.status_code != 404:
            break
    if r is None or r.status_code == 429 or r.status_code >= 500:
        return None, "rate_limited"
    if r.status_code == 404:
        return None, "not_found"
    jobs = [j for j in r.json() if isinstance(j, dict) and j.get("id")]
    return jobs, [str(j["id"]) for j in jobs]


def scan(token: str) -> list[dict]:
    jobs, ids = list_board(token)
    now = int(time.time())
    if jobs is None:
        return [{"kind": "board", "key": f"board:{ATS}:{token}:{now}", "ats": ATS, "board_token": token, "error": ids}]
    recs = [{"kind": "job_raw", "key": f"job:{ATS}:{token}:{ids[i]}:{fp(j)[:12]}", "ats": ATS, "board_token": token,
             "company_name": token, "raw": j, "fp": fp(j)} for i, j in enumerate(jobs)]
    recs.append({"kind": "board", "key": f"board:{ATS}:{token}:{now}", "ats": ATS, "board_token": token, "open_ids": ids})
    return recs


# ------------------------------------------------------------------ forms
def capture(item: str) -> dict:
    token, _, ext = item.partition(":")
    base = {"kind": "form_raw", "ats": ATS, "board_token": token, "external_id": ext}
    try:
        if ATS == "greenhouse":
            r = call("GET", f"https://boards-api.greenhouse.io/v1/boards/{token}/jobs/{ext}?questions=true&pay_transparency=true")
            if r is None or r.status_code == 429 or r.status_code >= 500:
                return {**base, "key": f"form:{ATS}:{token}:{ext}:err{int(time.time())}", "error": "rate_limited_or_unavailable"}
            raw = {"gone": True} if r.status_code == 404 else {"raw": r.json()}
        elif ATS == "ashby":
            r = call("POST", "https://jobs.ashbyhq.com/api/non-user-graphql?op=ApiJobPosting", json={
                "operationName": "ApiJobPosting", "query": ASHBY_JOB_QUERY,
                "variables": {"organizationHostedJobsPageName": unquote(token), "jobPostingId": ext}})
            if r is None or r.status_code == 429 or r.status_code >= 500:
                return {**base, "key": f"form:{ATS}:{token}:{ext}:err{int(time.time())}", "error": "rate_limited_or_unavailable"}
            posting = (r.json().get("data") or {}).get("jobPosting")
            raw = {"gone": True} if not posting else {"raw": posting}
        else:
            posting = page = None
            for api, jobs in (("api.lever.co", "jobs.lever.co"), ("api.eu.lever.co", "jobs.eu.lever.co")):
                r = call("GET", f"https://{api}/v0/postings/{token}/{ext}")
                if r is not None and r.status_code != 404:
                    posting = r
                    page = call("GET", f"https://{jobs}/{token}/{ext}/apply")
                    break
            if posting is None:
                raw = {"gone": True}
            elif posting.status_code >= 400 or page is None or page.status_code >= 400:
                return {**base, "key": f"form:{ATS}:{token}:{ext}:err{int(time.time())}", "error": "rate_limited_or_unavailable"}
            else:
                raw = {"raw": {"posting": posting.json(), "apply_html": page.text}}
    except Exception as e:
        return {**base, "key": f"form:{ATS}:{token}:{ext}:err{int(time.time())}", "error": f"{e.__class__.__name__}: {str(e)[:150]}"}
    return {**base, "key": f"form:{ATS}:{token}:{ext}:{fp(raw)[:12]}", **raw}


# ------------------------------------------------------------------ main
records: list[dict] = []
skipped = 0
if KIND == "boards":
    tokens = [t for t in os.environ.get("BOARDS", "").split(",") if t]
    with ThreadPoolExecutor(THREADS) as pool:
        for recs in pool.map(scan, tokens):
            if len(records) + len(recs) > MAX_RECORDS and records:
                skipped += 1                                  # not delivered: its lease runs out and it is offered again
                continue
            records += recs
else:
    items = [t for t in os.environ.get("JOBS", "").split(",") if t]
    with ThreadPoolExecutor(THREADS) as pool:
        records = list(pool.map(capture, items))

rate_limited = sum(1 for r in records if r.get("error") in ("rate_limited", "rate_limited_or_unavailable"))
out = {"records": records, "http_status": 200}
if records and rate_limited >= max(3, len(records) // 2):      # the host is pushing back: let Krawlr back off and retry the unit
    out = {"records": [], "http_status": 429, "retry_after_seconds": 300}
json.dump(out, open(os.environ["KRAWLR_OUTPUT"], "w"))
print(f"{ATS} {KIND} unit={os.environ.get('UNIT', '-')} records={len(records)} skipped_boards={skipped} "
      f"rate_limited={rate_limited} requests={stats['requests']} 429={stats['429']} errors={stats['errors']}")
sys.exit(0)
