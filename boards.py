#!/usr/bin/env python3
"""boards.py: poll English job boards and feed the jobwatch pipeline (same filter, matches.jsonl, webhook).

Sources (one small adapter each, a failing source never breaks the others):
  himalayas, tether, hn, cryptojobslist, web3career, qtforum, wwr, remoteok, hhru

Each item is normalized to the monitor.py record plus board fields:
  {source, channel (=board name), board, title, company, link, date (ISO UTC),
   location, restrictions, ru_ok (True/False/None), salary, text, keywords}
Dedupe: state/seen.sqlite table board_seen (URL) + seen_text (text hash, shared with monitor).
First time a source is seen it is SEEDED: all items marked seen, matches go to
boards_initial.jsonl only (no webhook, no matches.jsonl).

Usage: venv/bin/python boards.py [--once] [--loop] [--interval 1800] [--only himalayas,hn]
                                 [--dry-run] [--log-file logs/boards.log] [-v]
"""
from __future__ import annotations

import argparse, asyncio, html, json, logging, os, random, re, sqlite3, sys, time
import urllib.error, urllib.parse, urllib.request
import ssl
import certifi
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path

from jobwatch_common import (BASE, MATCHES_FILE, SEEN_DB, MatchFilter, Webhook, text_hash)
import hh_ru

log = logging.getLogger("jobwatch.boards")
INITIAL_FILE = BASE / "boards_initial.jsonl"
UA = "Mozilla/5.0 (X11; Linux x86_64) jobwatch-boards/1.0 (personal job alerts; low volume)"
TIMEOUT = 30
MAX_TEXT = 6000


# ------------------------------------------------------------------ http
class Http:
    def __init__(self, min_gap: float = 2.0):
        self.min_gap, self.last = min_gap, {}
        self.ssl_context = ssl.create_default_context()
        self.ssl_context.load_verify_locations(cafile=certifi.where())

    def get(self, url: str, accept: str = "*/*", tries: int = 3) -> bytes:
        host = urllib.parse.urlsplit(url).netloc
        delay = 10.0
        for attempt in range(1, tries + 1):
            wait = self.last.get(host, 0) + self.min_gap - time.time()
            if wait > 0:
                time.sleep(wait)
            self.last[host] = time.time()
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept,
                                                       "Accept-Language": "en"})
            try:
                with urllib.request.urlopen(req, timeout=TIMEOUT, context=self.ssl_context) as r:
                    return r.read()
            except urllib.error.HTTPError as e:
                if e.code in (429, 500, 502, 503, 504) and attempt < tries:
                    ra = e.headers.get("Retry-After", "")
                    s = min(int(ra), 120) if ra.isdigit() else delay
                    log.warning("%s -> HTTP %s, retry in %ss", url, e.code, s)
                    time.sleep(s); delay *= 2; continue
                raise
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                if attempt < tries:
                    log.warning("%s -> %r, retry in %ss", url, e, delay)
                    time.sleep(delay); delay *= 2; continue
                raise
        raise RuntimeError("unreachable")

    def json(self, url):
        return json.loads(self.get(url, "application/json"))

    def xml(self, url):
        return ET.fromstring(self.get(url, "application/rss+xml, application/xml, text/xml"))


# ------------------------------------------------------------------ helpers
_TAG = re.compile(r"<[^>]+>")


def strip_html(s: str | None) -> str:
    if not s:
        return ""
    s = re.sub(r"(?i)<br\s*/?>|</p>|</li>|</h\d>|<p>", "\n", s)
    s = html.unescape(_TAG.sub(" ", s))
    s = re.sub(r"[ \t\r\f\v]+", " ", s)
    return re.sub(r"\n\s*\n+", "\n", s).strip()


def iso(v) -> str | None:
    try:
        if v is None or v == "":
            return None
        if isinstance(v, (int, float)) or (isinstance(v, str) and v.isdigit()):
            return datetime.fromtimestamp(int(v), timezone.utc).isoformat()
        if isinstance(v, str) and re.match(r"^\w{3}, ", v):
            return parsedate_to_datetime(v).astimezone(timezone.utc).isoformat()
        s = v.replace(" UTC", "+00:00").replace("Z", "+00:00")
        d = datetime.fromisoformat(s)
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
        return d.astimezone(timezone.utc).isoformat()
    except Exception:
        return str(v)


WORLD = re.compile(r"(?i)\b(worldwide|anywhere|global(ly)?|any (country|location)|remote \(global\))\b")
RUSSIA = re.compile(r"(?i)\b(russia|russian federation|россия|cis)\b")


def ru_status(restr: list[str] | str | None) -> bool | None:
    """True = Russia explicitly allowed or worldwide; False = restricted list without Russia; None = unknown."""
    if isinstance(restr, list):
        if not restr:
            return True
        joined = ", ".join(restr)
        if RUSSIA.search(joined) or WORLD.search(joined):
            return True
        return False
    if isinstance(restr, str) and restr:
        if RUSSIA.search(restr) or WORLD.search(restr):
            return True
    return None


def rec(source, board, title, company, link, date, location="", restrictions=None,
        salary=None, body="", tags=None, ru_ok="auto"):
    body = (body or "").strip()
    restr_txt = ", ".join(restrictions) if isinstance(restrictions, list) else (restrictions or "")
    if isinstance(restrictions, list) and not restrictions:
        restr_txt = "worldwide (no location restrictions listed)"
    head = [f"{title}" + (f" @ {company}" if company else "")]
    if location: head.append(f"Location: {location}")
    if restr_txt: head.append(f"Allowed countries/restrictions: {restr_txt}")
    if salary: head.append(f"Salary: {salary}")
    if tags: head.append("Tags: " + ", ".join(tags))
    text = "\n".join(head) + "\n\n" + body
    return {
        "source": source, "channel": board, "board": board,
        "title": title, "company": company or "", "link": link, "date": date,
        "location": location or "", "restrictions": restr_txt,
        "ru_ok": ru_status(restrictions if restrictions is not None else location) if ru_ok == "auto" else ru_ok,
        "salary": salary or "", "text": text[:MAX_TEXT],
    }


def salary_str(lo, hi, cur=None, period=None):
    if not lo and not hi:
        return ""
    cur = cur or "USD"
    rng = f"{lo or '?'}–{hi or '?'}"
    return f"{rng} {cur}" + (f"/{period}" if period else "")


# ------------------------------------------------------------------ adapters
def a_himalayas(http: Http) -> list[dict]:
    out, seen = [], set()
    plan = [("qt", 1), ("qml", 1), ("c++", 3), ("rust", 2), ("wallet", 1), ("igaming", 1), ("casino", 1)]
    for q, pages in plan:
        for page in range(1, pages + 1):
            url = f"https://himalayas.app/jobs/api/search?q={urllib.parse.quote(q)}" + (f"&page={page}" if page > 1 else "")
            jobs = http.json(url).get("jobs", [])
            for j in jobs:
                link = j.get("guid") or (j.get("applicationLink") or "").split("?")[0]
                if not link or link in seen:
                    continue
                seen.add(link)
                restr = j.get("locationRestrictions") or []
                out.append(rec("himalayas", "Himalayas", j.get("title", ""), j.get("companyName"), link,
                               iso(j.get("pubDate")), "Remote" + (f" ({', '.join(restr)})" if restr else " (worldwide)"),
                               restr, salary_str(j.get("minSalary"), j.get("maxSalary"), j.get("currency"), j.get("salaryPeriod")),
                               strip_html(j.get("description")),
                               tags=(j.get("employmentType") and [j["employmentType"]] or []) + (j.get("seniority") or []) + (j.get("categories") or [])[:8]))
            if len(jobs) < 20:
                break
    return out


def a_tether(http: Http) -> list[dict]:
    out = []
    for o in http.json("https://tether.recruitee.com/api/offers/").get("offers", []):
        title = o.get("title", "")
        loc = o.get("location") or ""
        if o.get("remote"): loc = (loc + " / remote").strip(" /")
        m = re.search(r"\(([^)]*remote[^)]*)\)", title, re.I)
        restr = m.group(1) if m else (o.get("country") or "")
        if m and not re.search(r"(?i)worldwide|global", restr):
            restr += f" (listed under {o.get('country')})"
        sal = o.get("salary") or {}
        out.append(rec("tether", "Tether careers", title, o.get("company_name") or "Tether", o.get("careers_url"),
                       iso(o.get("published_at")), loc, restr,
                       salary_str(sal.get("min"), sal.get("max"), sal.get("currency"), sal.get("period")),
                       strip_html((o.get("description") or "") + "\n" + (o.get("requirements") or "")),
                       tags=[o.get("department") or "", o.get("category_code") or ""]))
    return out


def a_hn(http: Http) -> list[dict]:
    hits = http.json("https://hn.algolia.com/api/v1/search_by_date?tags=story,author_whoishiring&hitsPerPage=10")["hits"]
    story = next((h for h in hits if "who is hiring" in h.get("title", "").lower()), None)
    if not story:
        raise RuntimeError("no Who is hiring thread found")
    item = http.json(f"https://hn.algolia.com/api/v1/items/{story['objectID']}")
    board = "HN " + re.sub(r"(?i)^ask hn:\s*", "", story["title"])
    out = []
    for c in item.get("children", []):
        body = strip_html(c.get("text"))
        if not body:
            continue
        first = body.split("\n", 1)[0]
        parts = [p.strip() for p in first.split("|")]
        loc = next((p for p in parts if re.search(r"(?i)remote|onsite|hybrid|\b[A-Z][a-z]+, [A-Z]{2}\b", p)), "")
        out.append(rec("hn", board, first[:160], parts[0][:80] if parts else "", f"https://news.ycombinator.com/item?id={c['id']}",
                       iso(c.get("created_at")), loc, loc, None, body))
    return out


def _rss_items(root):
    for it in root.iter("item"):
        g = lambda tag: (it.findtext(tag) or "").strip()
        yield it, g


def a_cryptojobslist(http: Http) -> list[dict]:
    out = []
    for it, g in _rss_items(http.xml("https://api.cryptojobslist.com/jobs.rss")):
        desc = strip_html(g("description") or g("{http://purl.org/rss/1.0/modules/content/}encoded"))
        cats = [c.text for c in it.findall("category") if c.text]
        title = g("title")
        m = re.search(r"\bat\s+(.+)$", title)
        loc = g("{http://search.yahoo.com/mrss/}location") or g("{http://purl.org/dc/elements/1.1/}coverage") or ""
        date = iso(g("pubDate")) or datetime.now(timezone.utc).isoformat()   # feed has no dates -> first seen
        out.append(rec("cryptojobslist", "CryptoJobsList", title, g("{http://purl.org/dc/elements/1.1/}creator") or (m.group(1) if m else ""),
                       g("link").split("?")[0], date, loc, loc or None, None, desc, tags=cats))
    return out


_W3_ROW = re.compile(r'<tr data-jobid=(\d+)[^>]*table_row">(.*?)</tr>', re.S)


def a_web3career(http: Http) -> list[dict]:
    out, seen = [], set()
    for page, tag in (("c++-jobs", "C++"), ("rust-jobs", "Rust")):
        h = http.get(f"https://web3.career/{page}", "text/html").decode("utf-8", "replace")
        rows = _W3_ROW.findall(h)
        if not rows:
            raise RuntimeError(f"web3.career/{page}: no rows parsed (layout changed?)")
        for jid, row in rows:
            href = re.search(r'href="(/[^"]+/%s)"' % jid, row)
            link = "https://web3.career" + href.group(1) if href else f"https://web3.career/{jid}"
            if link in seen:
                continue
            seen.add(link)
            t = lambda rx: strip_html((re.search(rx, row, re.S) or [None, ""])[1])
            title = t(r"<h2[^>]*>(.*?)</h2>")
            company = t(r"<h3[^>]*>(.*?)</h3>")
            loc = t(r'job-location-mobile>(.*?)</span>\s*</div>').replace("📍", "").replace(" ,", ",").strip(" ,")
            date = (re.search(r'<time datetime="([^"]+)"', row) or [None, None])[1]
            sal = t(r'text-salary"[^>]*>(.*?)</p>')
            if "estimated_star" in row and sal: sal += " (estimated by web3.career)"
            tags = [x.strip().replace("c plus plus", "c++") for x in re.findall(r'my-badge-muted">\s*<a[^>]*>(.*?)</a>', row, re.S)]
            out.append(rec("web3career", "web3.career", title, company, link, iso(date), loc, loc or None, sal,
                           f"Listed on web3.career /{page}", tags=tags))
    return out


SEEKER = re.compile(r"(?i)(job wanted|open (to|for) (work|new|international|opportunit|qt|project)|available for|"
                    r"need an? .*\bjob|do you need|looking for .*\b(position|jobs?|work|role)\b|i'?m looking|\bi am\b|for me\b|"
                    r"\d+\s*years? (of )?experience|^experienced .*(developer|engineer)|for hire|hire me|my services|"
                    r"seeking (a |new )?(job|role|position|opportunit))")


def a_qtforum(http: Http) -> list[dict]:
    out = []
    for it, g in _rss_items(http.xml("https://forum.qt.io/category/23.rss")):
        title = html.unescape(g("title"))
        body = strip_html(g("description"))
        r = rec("qtforum", "Qt Forum Jobs", title, g("author") or "", g("link"), iso(g("pubDate")), "", None, None, body)
        if SEEKER.search(title):
            r["_skip"] = "job seeker post"
        out.append(r)
    return out


def a_wwr(http: Http) -> list[dict]:
    out, seen = [], set()
    for feed in ("categories/remote-programming-jobs.rss", "categories/remote-back-end-programming-jobs.rss",
                 "categories/remote-full-stack-programming-jobs.rss", "remote-jobs.rss"):
        for it, g in _rss_items(http.xml(f"https://weworkremotely.com/{feed}")):
            link = g("link") or g("guid")
            if link in seen:
                continue
            seen.add(link)
            title = g("title")
            company, _, role = title.partition(": ")
            region = g("region")
            out.append(rec("wwr", "We Work Remotely", role or title, company if role else "", link, iso(g("pubDate")),
                           region, region or None, None, strip_html(g("description")), tags=[g("category")]))
    return out


def a_remoteok(http: Http) -> list[dict]:
    out = []
    for j in http.json("https://remoteok.com/api"):
        if "id" not in j:
            continue
        loc = j.get("location") or ""
        out.append(rec("remoteok", "Remote OK", j.get("position", ""), j.get("company"), j.get("url") or f"https://remoteok.com/remote-jobs/{j['id']}",
                       iso(j.get("date") or j.get("epoch")), loc or "Remote", loc or None,
                       salary_str(j.get("salary_min"), j.get("salary_max")), strip_html(j.get("description")),
                       tags=j.get("tags") or []))
    return out


def a_hhru(http, st=None, dry_run=False, seed=False):
    """hh.ru website search via the local VPN proxy only. See hh_ru.py."""
    return hh_ru.collect_for_poller(
        url_is_seen=(st.url_seen if st is not None else None),
        dry_run=dry_run,
        seed=seed,
    )


ADAPTERS = {"himalayas": a_himalayas, "tether": a_tether, "hn": a_hn, "cryptojobslist": a_cryptojobslist,
            "web3career": a_web3career, "qtforum": a_qtforum, "wwr": a_wwr, "remoteok": a_remoteok,
            "hhru": a_hhru}


# ------------------------------------------------------------------ state
class BoardState:
    def __init__(self, path: Path = SEEN_DB):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(path), timeout=60, check_same_thread=False)  # hhru adapter reads it from a worker thread
        self.db.execute("PRAGMA busy_timeout=60000")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS seen_text (hash TEXT PRIMARY KEY, ts REAL, link TEXT);
        CREATE TABLE IF NOT EXISTS board_seen (url TEXT PRIMARY KEY, source TEXT, ts REAL, hash TEXT, matched INTEGER);
        CREATE TABLE IF NOT EXISTS board_meta (source TEXT PRIMARY KEY, seeded REAL, last_ok REAL, last_err TEXT, last_count INTEGER);
        """)
        self.db.commit()

    def seeded(self, src):
        row = self.db.execute("SELECT seeded FROM board_meta WHERE source=?", (src,)).fetchone()
        return row is not None and row[0] is not None
    def url_seen(self, url): return self.db.execute("SELECT 1 FROM board_seen WHERE url=?", (url,)).fetchone() is not None
    def text_seen(self, h): return self.db.execute("SELECT 1 FROM seen_text WHERE hash=?", (h,)).fetchone() is not None

    def mark(self, url, src, h, matched):
        self.db.execute("INSERT OR IGNORE INTO board_seen VALUES (?,?,?,?,?)", (url, src, time.time(), h, int(matched)))
        if matched:
            self.db.execute("INSERT OR IGNORE INTO seen_text VALUES (?,?,?)", (h, time.time(), url))

    def finish(self, src, ok, count=0, err=None, seed=False):
        row = self.db.execute("SELECT seeded FROM board_meta WHERE source=?", (src,)).fetchone()
        seeded = (row[0] if row else None) or (time.time() if seed else None)
        if ok:
            self.db.execute("INSERT INTO board_meta VALUES (?,?,?,?,?) ON CONFLICT(source) DO UPDATE SET "
                            "seeded=excluded.seeded, last_ok=excluded.last_ok, last_err=NULL, last_count=excluded.last_count",
                            (src, seeded, time.time(), None, count))
        else:
            self.db.execute("INSERT INTO board_meta (source, seeded, last_err) VALUES (?,?,?) ON CONFLICT(source) DO UPDATE SET last_err=excluded.last_err",
                            (src, seeded, (err or "")[:300]))
        self.db.commit()


def board_check(flt, r: dict) -> tuple[bool, list[str], list[str]]:
    """Boards are stricter than Telegram: crypto/iGaming boards mention usdt/wallet/crypto in almost every
    posting, so niche+tech only counts in the HEADER (title, company, tags); strong keywords (Qt/QML/C++/Rust/...)
    count anywhere in the text. Negative patterns apply to the whole text.
    Evaluated per profile; returns (ok, keywords, matching profile ids)."""
    text = r["text"]
    header = text.split("\n\n", 1)[0]
    return flt.board_check(text, header)


def dedupe_hash(r: dict) -> str:
    # title+company+body (without the board-specific header) so the same role on several boards / country copies collapses
    body = r["text"].split("\n\n", 1)[-1]
    return text_hash(f"{r['title']}|{r['company']}|{body[:3000]}".lower())


def append_line(path: Path, obj: dict):
    data = (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(str(path), os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, data)
    finally:
        os.close(fd)


# ------------------------------------------------------------------ cycle
async def cycle(a, flt: MatchFilter, st: BoardState, hook: Webhook) -> dict:
    flt.reload()
    http = Http()
    summary, t0 = {}, time.time()
    for name, fn in ADAPTERS.items():
        if a.only and name not in a.only:
            continue
        ts = time.time()
        try:
            if name == "hhru":
                seeding = not st.seeded(name)
                items = await asyncio.to_thread(fn, http, st, a.dry_run, seeding)
            else:
                items = await asyncio.to_thread(fn, http)
        except (hh_ru.HhBlocked, hh_ru.HhUnavailable) as e:
            log.error("source %s BLOCKED/UNAVAILABLE: %s", name, e)
            st.finish(name, False, err=repr(e))
            summary[name] = f"FAIL {type(e).__name__}"
            continue
        except Exception as e:
            log.error("source %s FAILED: %r", name, e)
            st.finish(name, False, err=repr(e))
            summary[name] = f"FAIL {type(e).__name__}"
            continue
        seeding = not st.seeded(name)
        new = matched = sent = 0
        for r in items:
            if not r.get("link"):
                continue
            if st.url_seen(r["link"]):
                continue
            new += 1
            h = dedupe_hash(r)
            skip = r.pop("_skip", None)
            ok, kws, profiles = board_check(flt, r) if not skip else (False, [], [])
            dup = ok and st.text_seen(h)
            if not a.dry_run:
                st.mark(r["link"], name, h, ok and not dup)
            if not ok:
                continue
            if dup:
                log.info("duplicate text skipped: %s", r["link"]); continue
            matched += 1
            r["keywords"] = kws
            r["profiles"] = profiles
            if seeding:
                r["seeded_at"] = datetime.now(timezone.utc).isoformat()
                if not a.dry_run: append_line(INITIAL_FILE, r)
                continue
            log.info("MATCH [%s] %s | %s | %s | ru_ok=%s", name, r["title"][:80], r["company"][:40], r["link"], r["ru_ok"])
            if a.dry_run:
                continue
            append_line(MATCHES_FILE, r)
            if await hook.send(r):
                sent += 1
        if not a.dry_run:
            st.db.commit()
            st.finish(name, True, len(items), seed=seeding)
        summary[name] = f"{len(items)} items, {new} new, {matched} match" + (" (SEEDED, no webhook)" if seeding else f", {sent} webhooked")
        log.info("source %s: %s in %.1fs", name, summary[name], time.time() - ts)
    log.info("cycle done in %.1fs: %s", time.time() - t0, json.dumps(summary, ensure_ascii=False))
    return summary


def setup_logging(log_file, verbose):
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    root = logging.getLogger(); root.setLevel(logging.DEBUG if verbose else logging.INFO)
    h = logging.StreamHandler(sys.stdout); h.setFormatter(fmt); root.addHandler(h)
    if log_file:
        fh = RotatingFileHandler(log_file, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
        fh.setFormatter(fmt); root.addHandler(fh)


async def main(a) -> int:
    flt, st, hook = MatchFilter.from_files(), BoardState(), Webhook.from_env()
    log.info("boards poller start: sources=%s interval=%ss webhook=%s", a.only or list(ADAPTERS), a.interval, bool(hook.url))
    while True:
        try:
            await cycle(a, flt, st, hook)
        except Exception as e:
            log.exception("cycle crashed: %r", e)
        if not a.loop:
            return 0
        await asyncio.sleep(a.interval + random.uniform(0, 60))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--loop", action="store_true")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--interval", type=int, default=1800)
    ap.add_argument("--only", type=lambda s: [x.strip() for x in s.split(",") if x.strip()], default=None)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--log-file")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    setup_logging(a.log_file, a.verbose)
    sys.exit(asyncio.run(main(a)))
