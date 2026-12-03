"""Moneycontrol headlines via Google News RSS (stdlib only, no requirements).

moneycontrol.com itself sits behind Akamai bot protection and answers automated clients with 403,
so this task reads Google News' public RSS search for `site:moneycontrol.com` instead. It never
touches moneycontrol.com.

Each run queries two windows and merges them: `when:1h` catches the freshest stories, and
`when:1d` covers the rest of the day (that feed is capped at 100 items ranked by Google, so it
misses some of the newest).

Task env vars (all optional):
  NEWS_QUERIES   ';'-separated search queries
                 (default: site:moneycontrol.com when:1h;site:moneycontrol.com when:1d)
  NEWS_MAX_AGE_HOURS  drop items published earlier than this (default: 36; Google also lists
                 years-old pages it recrawled)
  NEWS_SOURCES   comma-separated allowed source names, case-insensitive
                 (default: Moneycontrol.com; empty = keep every source, e.g. Moneycontrol Hindi)
  NEWS_MAX       max items read per query      (default: 100)
  NEWS_HL / NEWS_GL / NEWS_CEID  locale        (default: en-IN / IN / IN:en)

Cleaning:
  * Non-articles are dropped: section / landing pages ("Business News, Economic News...",
    "... | Moneycontrol"), stock-quote pages ("X Share Price, X Stock Price, ..."), keyword-list
    titles, one- or two-word titles ("World", "Open IPO") and anything older than
    NEWS_MAX_AGE_HOURS. Google re-issues such pages under new guids, so they would otherwise
    keep appearing as "new".
  * `guid` is a stable key derived from the normalised headline + source, so the same story
    re-issued by Google with a different guid is still a duplicate. Google's own id is kept as
    `google_guid`.

App settings: dedup_mode=skip, unique_key=guid.

Standalone validation (no platform needed):
  python moneycontrol_news.py --validate        # fetch, validate, print a summary + 5 samples
"""
import email.utils
import hashlib
import json
import os
import pathlib
import re
import sys
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone

QUERIES = [q.strip() for q in os.environ.get(
    "NEWS_QUERIES", os.environ.get("NEWS_QUERY", "site:moneycontrol.com when:1h;site:moneycontrol.com when:1d")
).split(";") if q.strip()]
MAX_AGE_HOURS = float(os.environ.get("NEWS_MAX_AGE_HOURS", "36"))
MAX_ITEMS = int(os.environ.get("NEWS_MAX", "100"))
HL, GL, CEID = os.environ.get("NEWS_HL", "en-IN"), os.environ.get("NEWS_GL", "IN"), os.environ.get("NEWS_CEID", "IN:en")
UA = "krawlr/1.0 (+https://krawlr.xyz; news monitor)"
SOURCES = {x.strip().lower() for x in os.environ.get("NEWS_SOURCES", "Moneycontrol.com").split(",") if x.strip()}
REQUIRED = ("guid", "title", "link", "published_at", "source")

# Moneycontrol section / landing pages that Google News lists like articles.
SECTION_PATTERNS = [
    re.compile(p, re.I) for p in (
        r"^business news, economic news",
        r"\| moneycontrol$",
        r"^(latest )?india news, latest india news",
        r"^trending news on ",
        r"^latest news in shorts",
        r"^forum discussion on ",
        r"^opinion about share/stock market",
        r"stock/share tips$",
        r"^(live )?(stock|share) market (news|updates)( today)?$",
    )
]
QUOTE_PAGE = re.compile(r"share price, .*stock price", re.I)
KEYWORD_WORDS = re.compile(r"\b(news|price|rate|stocks?|shares?|market|live|reports?)\b", re.I)


def url_for(query: str) -> str:
    return "https://news.google.com/rss/search?" + urllib.parse.urlencode({"q": query, "hl": HL, "gl": GL, "ceid": CEID})


def normalise(title: str) -> str:
    t = unicodedata.normalize("NFKC", title).lower()
    t = re.sub(r"[‘’“”'\"]", "", t)
    t = re.sub(r"[^\w\s]", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def is_section_page(title: str) -> bool:
    """True for pages that are not articles. Each rule was taken from pages seen in the live feed."""
    t = title.strip()
    if any(p.search(t) for p in SECTION_PATTERNS) or QUOTE_PAGE.search(t):
        return True
    if len(t.split()) <= 2:  # "World", "India", "Open IPO", "Personal Finance"
        return True
    # Keyword-list titles: "Business News: Stock and Share Market News, Economy and Finance News, ..."
    return t.count(",") >= 3 and len(KEYWORD_WORDS.findall(t)) >= 4


def fetch(url: str) -> tuple[int, dict, bytes]:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/rss+xml, application/xml;q=0.9"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers or {}), e.read() or b""


def parse(body: bytes, query: str) -> list[dict]:
    """All items of one feed, unfiltered."""
    root = ET.fromstring(body)
    channel = root.find("channel")
    if channel is None:
        raise ValueError("not an RSS document (no <channel>)")
    now = datetime.now(timezone.utc).isoformat()
    items = []
    for it in channel.findall("item")[:MAX_ITEMS]:
        title = (it.findtext("title") or "").strip()
        src_el = it.find("source")
        source = (src_el.text or "").strip() if src_el is not None else ""
        source_url = src_el.get("url", "") if src_el is not None else ""
        # Google appends " - <Source>" to titles; keep the clean headline separately.
        headline = title[: -len(source) - 3] if source and title.endswith(" - " + source) else title
        try:
            published = email.utils.parsedate_to_datetime(it.findtext("pubDate") or "").astimezone(timezone.utc).isoformat()
        except (TypeError, ValueError):
            published = None
        items.append({
            "guid": hashlib.sha256(f"{normalise(headline)}|{source.lower()}".encode()).hexdigest()[:24],
            "google_guid": (it.findtext("guid") or "").strip(),
            "title": headline,
            "link": (it.findtext("link") or "").strip(),
            "published_at": published,
            "source": source,
            "source_url": source_url,
            "query": query,
            "fetched_at": now,
        })
    return items


def clean(items: list[dict]) -> tuple[list[dict], dict[str, int]]:
    """Drop non-articles, old pages, other sources and duplicates; newest first."""
    stats = {"raw": len(items), "too_old": 0, "section_pages": 0, "other_sources": 0, "duplicates": 0}
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=MAX_AGE_HOURS)).isoformat()
    kept, seen = [], set()
    for r in items:
        if not r["published_at"] or r["published_at"] < cutoff:
            stats["too_old"] += 1
        elif is_section_page(r["title"]):
            stats["section_pages"] += 1
        elif SOURCES and r["source"].lower() not in SOURCES:
            stats["other_sources"] += 1
        elif r["guid"] in seen:
            stats["duplicates"] += 1
        else:
            seen.add(r["guid"])
            kept.append(r)
    kept.sort(key=lambda r: r["published_at"] or "", reverse=True)
    return kept, stats


def validate(responses: list[dict], items: list[dict]) -> list[str]:
    problems = []
    for resp in responses:
        if resp["status"] != 200:
            problems.append(f"{resp['query']}: HTTP {resp['status']}")
        elif "xml" not in resp["content_type"]:
            problems.append(f"{resp['query']}: unexpected content-type {resp['content_type']!r}")
        elif resp.get("error"):
            problems.append(f"{resp['query']}: {resp['error']}")
    for i, r in enumerate(items):
        missing = [k for k in REQUIRED if not r.get(k)]
        if missing:
            problems.append(f"item {i} missing {missing}")
        if r.get("source") and "moneycontrol" not in r["source"].lower():
            problems.append(f"item {i} source is {r['source']!r}, not Moneycontrol")
    guids = [r["guid"] for r in items]
    if len(guids) != len(set(guids)):
        problems.append(f"{len(guids) - len(set(guids))} duplicate guids")
    return problems


def main() -> int:
    responses, raw = [], []
    for query in QUERIES:
        status, headers, body = fetch(url_for(query))
        h = {k.lower(): v for k, v in headers.items()}
        resp = {"query": query, "status": status, "content_type": h.get("content-type", ""),
                "retry_after": h.get("retry-after", ""), "bytes": len(body), "items": 0}
        if status == 200:
            try:
                items = parse(body, query)
                resp["items"] = len(items)
                raw += items
            except (ET.ParseError, ValueError) as e:
                resp["error"] = f"parse error: {e}"
        responses.append(resp)
        if status == 429:
            break  # back off; don't hit the next query too
    items, stats = clean(raw)
    problems = validate(responses, items)
    worst = next((r for r in responses if r["status"] == 429), None) or next((r for r in responses if r["status"] != 200), None)
    http_status = worst["status"] if worst else 200

    if "--validate" in sys.argv or "KRAWLR_OUTPUT" not in os.environ:
        print(json.dumps({"queries": responses, "http_status": http_status, "items": len(items), "filtered": stats,
                          "newest": items[0]["published_at"] if items else None,
                          "oldest": items[-1]["published_at"] if items else None,
                          "problems": problems, "sample": items[:5]}, indent=2, ensure_ascii=False))
        return 0 if not problems else 1

    out = {"http_status": http_status, "records": items}
    if http_status == 429:
        ra = worst["retry_after"]
        out["retry_after_seconds"] = int(ra) if ra.isdigit() else None
    elif not any(r["status"] == 200 and not r.get("error") for r in responses):
        out["status"] = "failed"
        out["error"] = "; ".join(problems) or f"HTTP {http_status}"
    # A quiet hour (0 new articles) is a success; one failed query out of two still stores the other's items.
    print(f"kept {len(items)} items from {len(responses)} queries, http {http_status}, filtered {stats}, problems: {len(problems)}")
    for p in problems[:10]:
        print("  -", p)
    pathlib.Path(os.environ["KRAWLR_OUTPUT"]).write_text(json.dumps(out, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
