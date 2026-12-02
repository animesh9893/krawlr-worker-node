"""Example Python task: fetch a page, extract links, write records.

Paste into the admin portal Task Editor (type: python, requirements: requests, beautifulsoup4).
Set env var TARGET_URL on the task. The app's unique key should be "url".
"""
import json
import os
import pathlib
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

target = os.environ["TARGET_URL"]
resp = requests.get(target, timeout=30, headers={"User-Agent": "krawlr/1.0 (+https://krawlr.xyz)"})

out = {"http_status": resp.status_code, "records": []}
if resp.status_code == 429:
    # Tell the control plane to cool this domain down and retry later.
    ra = resp.headers.get("Retry-After", "")
    out["retry_after_seconds"] = int(ra) if ra.isdigit() else None
elif resp.ok:
    soup = BeautifulSoup(resp.text, "html.parser")
    for a in soup.select("a[href]")[:200]:
        out["records"].append({"url": urljoin(target, a["href"]), "text": a.get_text(strip=True)[:300]})
    # Large raw artifacts go to the app's blob store:
    pathlib.Path(os.environ["KRAWLR_BLOB_DIR"], "page.html").write_text(resp.text)

pathlib.Path(os.environ["KRAWLR_OUTPUT"]).write_text(json.dumps(out))
