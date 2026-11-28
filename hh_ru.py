#!/usr/bin/env python3
"""hh.ru site scraper for the boards poller.

The public API (api.hh.ru) returns 403 from this box even through the Russian
exit, so we parse the website search and vacancy pages. All hh.ru traffic goes
ONLY through the local VPN proxy (HTTP 127.0.0.1:10809 / SOCKS 10808). Other
board adapters are unaffected.

Disable with JOBWATCH_HH=0.
"""
from __future__ import annotations

import html as htmllib
import json
import logging
import os
import random
import re
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from http.cookiejar import MozillaCookieJar
from pathlib import Path

log = logging.getLogger("jobwatch.boards.hhru")

BASE = Path(__file__).resolve().parent
STATE_DIR = BASE / "state"
COOKIE_PATH = STATE_DIR / "hh_cookies.txt"
VPN_START = Path("/home/box/vpn/start.sh")
HTTP_PROXY = "http://127.0.0.1:10809"
SOCKS_HOST, SOCKS_PORT = "127.0.0.1", 10808
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/120.0.0.0 Safari/537.36")
TIMEOUT = 30
MIN_GAP = 2.0
MAX_PAGES_DEFAULT = 3
ITEMS_ON_PAGE = 50

STATE_TMPL_RE = re.compile(
    r'<template[^>]*id="HH-Lux-InitialState">(.+?)</template>', re.S
)


class HhBlocked(Exception):
    """Captcha, 403, or a page we cannot parse. Caller must not seed."""


class HhUnavailable(Exception):
    """Local VPN proxy is down."""


def hh_disabled() -> bool:
    return os.environ.get("JOBWATCH_HH", "1").strip().lower() in {"0", "false", "no", "off"}


def proxy_up() -> bool:
    s = socket.socket()
    s.settimeout(1)
    try:
        s.connect((SOCKS_HOST, SOCKS_PORT))
        return True
    except OSError:
        return False
    finally:
        s.close()


def ensure_vpn() -> None:
    if proxy_up():
        return
    if not VPN_START.is_file():
        raise HhUnavailable("VPN start script missing")
    log.warning("hh.ru proxy is down, starting local VPN (no TUN, no global env)")
    env = {k: v for k, v in os.environ.items()
           if k.lower() not in {"http_proxy", "https_proxy", "all_proxy", "no_proxy"}}
    try:
        subprocess.run([str(VPN_START), "Russia"], env=env, timeout=45, check=False)
    except (OSError, subprocess.TimeoutExpired) as e:
        raise HhUnavailable(f"failed to start local VPN: {e!r}") from e
    for _ in range(20):
        time.sleep(0.25)
        if proxy_up():
            return
    raise HhUnavailable("local VPN proxy 127.0.0.1:10808 is down")


def _work_formats(wf) -> str:
    if not wf:
        return ""
    if isinstance(wf, dict) and "workFormatsElement" in wf:
        els = wf["workFormatsElement"]
        if isinstance(els, list):
            return ",".join(str(x) for x in els)
        return str(els)
    if isinstance(wf, list):
        names = []
        for x in wf:
            if isinstance(x, str):
                names.append(x)
            elif isinstance(x, dict):
                names.append(str(x.get("name") or x.get("@id") or x.get("id") or ""))
        return ",".join(n for n in names if n)
    return ""


def _salary(comp: dict | None) -> str:
    if not comp or comp.get("noCompensation"):
        return ""
    lo, hi = comp.get("from"), comp.get("to")
    cur = comp.get("currencyCode") or "RUR"
    if not lo and not hi:
        return ""
    rng = f"{lo or '?'}–{hi or '?'}"
    gross = comp.get("gross")
    tax = " gross" if gross is True else (" net" if gross is False else "")
    return f"{rng} {cur}{tax}"


def canonical_url(vacancy_id) -> str:
    return f"https://hh.ru/vacancy/{int(vacancy_id)}"


def _parse_state(html: str) -> dict:
    m = STATE_TMPL_RE.search(html)
    if not m:
        low = html.lower()
        title_m = re.search(r"<title[^>]*>(.*?)</title>", html, re.I | re.S)
        title = re.sub(r"\s+", " ", (title_m.group(1) if title_m else "")).strip()
        if "captcha" in low or "showcaptcha" in low or "captcha" in title.lower():
            raise HhBlocked("captcha")
        raise HhBlocked(f"no HH-Lux-InitialState (title={title[:80]!r})")
    return json.loads(htmllib.unescape(m.group(1)))


class HhClient:
    def __init__(self, min_gap: float = MIN_GAP):
        self.min_gap = min_gap
        self._last = 0.0
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        self.cookies = MozillaCookieJar(str(COOKIE_PATH))
        if COOKIE_PATH.exists():
            try:
                self.cookies.load(ignore_discard=True, ignore_expires=True)
            except Exception:
                pass
        handlers = [
            urllib.request.ProxyHandler({"http": HTTP_PROXY, "https": HTTP_PROXY}),
            urllib.request.HTTPCookieProcessor(self.cookies),
        ]
        self.opener = urllib.request.build_opener(*handlers)

    def _save_cookies(self) -> None:
        try:
            self.cookies.save(ignore_discard=True, ignore_expires=True)
            COOKIE_PATH.chmod(0o600)
        except OSError:
            pass

    def get(self, url: str, tries: int = 3) -> str:
        delay = 10.0
        last_err: Exception | None = None
        for attempt in range(1, tries + 1):
            wait = self._last + self.min_gap - time.time()
            if wait > 0:
                time.sleep(wait + random.uniform(0, 0.4))
            self._last = time.time()
            req = urllib.request.Request(
                url,
                headers={
                    "User-Agent": UA,
                    "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
                    "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
                },
            )
            try:
                with self.opener.open(req, timeout=TIMEOUT) as resp:
                    status = getattr(resp, "status", 200)
                    data = resp.read()
                    if status in (403, 429):
                        raise HhBlocked(f"HTTP {status}")
                    text = data.decode("utf-8", "replace")
                    self._save_cookies()
                    return text
            except HhBlocked:
                raise
            except urllib.error.HTTPError as e:
                last_err = e
                if e.code in (403, 429, 401):
                    raise HhBlocked(f"HTTP {e.code}") from e
                if e.code in (500, 502, 503, 504) and attempt < tries:
                    log.warning("hh.ru %s -> HTTP %s, retry in %ss", url.split("?")[0], e.code, delay)
                    time.sleep(delay)
                    delay *= 2
                    continue
                raise HhBlocked(f"HTTP {e.code}") from e
            except (urllib.error.URLError, TimeoutError, ConnectionError, socket.timeout) as e:
                last_err = e
                if attempt < tries:
                    log.warning("hh.ru request failed %r, retry in %ss", type(e).__name__, delay)
                    time.sleep(delay)
                    delay *= 2
                    continue
                raise
        raise last_err or RuntimeError("unreachable")

    def warmup(self) -> None:
        try:
            self.get("https://hh.ru/")
        except HhBlocked:
            raise
        except Exception as e:
            log.warning("hh.ru homepage warmup failed: %r", e)


# Query plan. Profiles listed here are a hint for logging; the boards poller still
# runs MatchFilter.board_check on the full text to set the record's profiles field.
# max_pages caps listing pagination (50 items each). First-run seed uses listings
# only; later cycles fetch the vacancy page for URLs not yet in board_seen.
QUERIES: list[dict] = [
    # Maksim: Moscow C++/Qt/QML, no experience / 1–3 years
    {"name": "m_qt_msk_noexp", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "Qt", "area": "1", "experience": "noExperience",
                "no_magic": "true", "ored_clusters": "true",
                "order_by": "publication_time", "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_qt_msk_1_3", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "Qt", "area": "1", "experience": "between1And3",
                "no_magic": "true", "ored_clusters": "true",
                "order_by": "publication_time", "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_qml_msk_noexp", "profiles": ["maksim"], "max_pages": 1,
     "params": {"text": "QML", "area": "1", "experience": "noExperience",
                "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_qml_msk_1_3", "profiles": ["maksim"], "max_pages": 1,
     "params": {"text": "QML", "area": "1", "experience": "between1And3",
                "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_cpp_qt_msk_1_3", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "C++ Qt", "area": "1", "experience": "between1And3",
                "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_cpp_msk_noexp", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "C++", "area": "1", "experience": "noExperience",
                "professional_role": "96", "no_magic": "true",
                "order_by": "publication_time", "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_qt_remote_noexp", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "Qt", "work_format": "REMOTE", "experience": "noExperience",
                "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_qt_remote_1_3", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "Qt", "work_format": "REMOTE", "experience": "between1And3",
                "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_1c_msk_noexp", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "программист 1С", "area": "1", "experience": "noExperience",
                "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_1c_junior_msk", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "младший программист 1С OR junior 1С OR стажер программист 1С OR помощник программиста 1С",
                "area": "1", "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_1c_stazher_msk", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "стажёр 1С OR стажер-разработчик 1С OR начинающий разработчик 1С",
                "area": "1", "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_1c_remote_noexp", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "программист 1С", "work_format": "REMOTE", "experience": "noExperience",
                "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "m_1c_junior_remote", "profiles": ["maksim"], "max_pages": 2,
     "params": {"text": "младший программист 1С OR junior 1С OR стажер программист 1С",
                "work_format": "REMOTE", "no_magic": "true",
                "order_by": "publication_time", "items_on_page": str(ITEMS_ON_PAGE)}},
    # Evgeniy: Qt/QML/C++ remote, any experience
    {"name": "e_qt_remote", "profiles": ["evgeniy"], "max_pages": 3,
     "params": {"text": "Qt", "work_format": "REMOTE", "no_magic": "true",
                "order_by": "publication_time", "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "e_qml_remote", "profiles": ["evgeniy"], "max_pages": 2,
     "params": {"text": "QML", "work_format": "REMOTE", "no_magic": "true",
                "order_by": "publication_time", "items_on_page": str(ITEMS_ON_PAGE)}},
    {"name": "e_cpp_remote", "profiles": ["evgeniy"], "max_pages": 3,
     "params": {"text": "C++", "work_format": "REMOTE", "professional_role": "96",
                "no_magic": "true", "order_by": "publication_time",
                "items_on_page": str(ITEMS_ON_PAGE)}},
]


def search_query(client: HhClient, query: dict) -> tuple[int, list[dict]]:
    """Return (exact_total, listing rows). Similar-query mixes are dropped."""
    max_pages = int(query.get("max_pages") or MAX_PAGES_DEFAULT)
    collected: list[dict] = []
    total = 0
    for page in range(max_pages):
        params = dict(query["params"])
        if page:
            params["page"] = str(page)
        url = "https://hh.ru/search/vacancy?" + urllib.parse.urlencode(params, doseq=True)
        html = client.get(url)
        data = _parse_state(html)
        vsr = data.get("vacancySearchResult") or {}
        total = int(vsr.get("totalResults") or 0)
        if total <= 0:
            log.info("hhru query %s: 0 exact (similar=%s)", query["name"],
                     vsr.get("mixingSimilarQueriesCount"))
            return 0, []
        vacs = vsr.get("vacancies") or []
        for v in vacs:
            vid = v.get("vacancyId")
            if not vid:
                continue
            company = v.get("company") or {}
            area = v.get("area") or {}
            collected.append({
                "id": int(vid),
                "link": canonical_url(vid),
                "title": v.get("name") or "",
                "company": company.get("name") or company.get("visibleName") or "",
                "area": area.get("name") or "",
                "experience": v.get("workExperience") or "",
                "internship": bool(v.get("internship")),
                "formats": _work_formats(v.get("workFormats")),
                "salary": _salary(v.get("compensation") or {}),
                "date": ((v.get("publicationTime") or {}).get("$")
                         or (v.get("publicationTimeIso"))),
            })
        if len(collected) >= total or len(vacs) < ITEMS_ON_PAGE:
            break
    # unique preserve order
    seen, out = set(), []
    for row in collected:
        if row["link"] in seen:
            continue
        seen.add(row["link"])
        out.append(row)
    log.info("hhru query %s: %d exact, listed %d (capped at %d pages)",
             query["name"], total, len(out), max_pages)
    return total, out


def _textify_html(raw: str) -> str:
    if not raw:
        return ""
    s = re.sub(r"(?i)<br\s*/?>|</p>|</li>|</h\d>", "\n", raw)
    s = re.sub(r"(?i)<li>", "- ", s)
    s = re.sub(r"<[^>]+>", " ", s)
    s = htmllib.unescape(s)
    s = re.sub(r"[ \t\r\f\v]+", " ", s)
    return re.sub(r"\n\s*\n+", "\n", s).strip()


def fetch_vacancy(client: HhClient, vacancy_id: int) -> dict:
    html = client.get(canonical_url(vacancy_id))
    data = _parse_state(html)
    vf = ((data.get("vacancyView") or {}).get("vacancyFull") or {})
    vac = vf.get("vacancy") or {}
    company = vac.get("company") or {}
    area = vac.get("area") or {}
    skills = vac.get("keySkills") or []
    skill_names = []
    for s in skills:
        if isinstance(s, str):
            skill_names.append(s)
        elif isinstance(s, dict):
            skill_names.append(str(s.get("name") or s.get("$") or ""))
    body = _textify_html(vac.get("description") or "")
    return {
        "id": int(vac.get("vacancyId") or vacancy_id),
        "link": canonical_url(vacancy_id),
        "title": vac.get("name") or "",
        "company": company.get("name") or company.get("visibleName") or "",
        "area": area.get("name") or "",
        "experience": vac.get("workExperience") or "",
        "internship": bool(vac.get("internship")),
        "formats": _work_formats(vac.get("workFormats")),
        "salary": _salary(vac.get("compensation") or {}),
        "date": vac.get("publicationTimeIso") or vac.get("lastChangeTimeIso"),
        "skills": [s for s in skill_names if s],
        "body": body,
    }


def collect_listings(client: HhClient | None = None) -> tuple[list[dict], dict[str, int]]:
    """Run all search queries. Returns (unique listing rows, per-query exact counts)."""
    ensure_vpn()
    client = client or HhClient()
    client.warmup()
    counts: dict[str, int] = {}
    by_link: dict[str, dict] = {}
    for q in QUERIES:
        total, rows = search_query(client, q)
        counts[q["name"]] = total
        hint = list(q.get("profiles") or [])
        for row in rows:
            prev = by_link.get(row["link"])
            if prev:
                prev.setdefault("_query_profiles", [])
                for p in hint:
                    if p not in prev["_query_profiles"]:
                        prev["_query_profiles"].append(p)
                continue
            row = dict(row)
            row["_query_profiles"] = list(hint)
            row["_query"] = q["name"]
            by_link[row["link"]] = row
    return list(by_link.values()), counts


def listing_to_record(row: dict, body: str = "") -> dict:
    """Build a boards-style record. Late-imports rec() to avoid a circular import."""
    from boards import rec, iso
    loc_parts = [row.get("area") or ""]
    if row.get("formats"):
        loc_parts.append(row["formats"])
    if row.get("experience"):
        loc_parts.append(f"exp={row['experience']}")
    if row.get("internship"):
        loc_parts.append("internship")
    location = ", ".join(p for p in loc_parts if p)
    tags = []
    if row.get("skills"):
        tags.extend(row["skills"][:12])
    body_txt = body or row.get("body") or ""
    header_bits = []
    if row.get("experience"):
        header_bits.append(f"Experience: {row['experience']}")
    r = rec(
        "hhru",
        "hh.ru",
        row.get("title") or "",
        row.get("company") or "",
        row["link"],
        iso(row.get("date")),
        location,
        "Russia / Moscow or remote (hh.ru)",
        row.get("salary") or "",
        body_txt,
        tags=tags or None,
        ru_ok=True,
    )
    r["_query_profiles"] = list(row.get("_query_profiles") or [])
    return r


def collect_vacancies(fetch_details_for: set[str] | None = None) -> tuple[list[dict], dict[str, int]]:
    """Search + optionally fetch vacancy pages for the given URL set.

    fetch_details_for:
      None  — do not fetch detail pages (used for first-run seed and dry-run counts)
      set() — fetch none
      set of urls — fetch those (typically URLs not yet in board_seen)
    """
    if hh_disabled():
        log.info("hhru disabled via JOBWATCH_HH")
        return [], {}
    client = HhClient()
    listings, counts = collect_listings(client)
    if not fetch_details_for:
        return [listing_to_record(row) for row in listings], counts
    out = []
    for row in listings:
        if row["link"] in fetch_details_for:
            try:
                detail = fetch_vacancy(client, row["id"])
                # keep query profile hints
                detail["_query_profiles"] = row.get("_query_profiles") or []
                out.append(listing_to_record(detail, detail.get("body") or ""))
            except HhBlocked as e:
                log.warning("hhru vacancy %s blocked: %s", row["link"], e)
                raise
            except Exception as e:
                log.warning("hhru vacancy %s failed: %r (using listing text)", row["link"], e)
                out.append(listing_to_record(row))
        else:
            out.append(listing_to_record(row))
    return out, counts


def collect_for_poller(url_is_seen=None, dry_run: bool = False, seed: bool = False):
    """Entry used by boards.py.

    On dry-run or first-run seed, only listing pages are fetched (no vacancy
    pages, no webhook). After the source is seeded, vacancy pages are fetched
    only for URLs not yet in board_seen.
    """
    if hh_disabled():
        log.info("hhru disabled via JOBWATCH_HH")
        return []
    ensure_vpn()
    client = HhClient()
    listings, counts = collect_listings(client)
    log.info("hhru listings unique=%d queries=%s", len(listings),
             json.dumps(counts, ensure_ascii=False))
    if dry_run or seed or url_is_seen is None:
        return [listing_to_record(row) for row in listings]
    out = []
    new_n = 0
    for row in listings:
        if url_is_seen(row["link"]):
            out.append(listing_to_record(row))
            continue
        new_n += 1
        try:
            detail = fetch_vacancy(client, row["id"])
            detail["_query_profiles"] = row.get("_query_profiles") or []
            out.append(listing_to_record(detail, detail.get("body") or ""))
        except HhBlocked:
            raise
        except Exception as e:
            log.warning("hhru vacancy %s failed: %r (using listing text)", row["link"], e)
            out.append(listing_to_record(row))
    log.info("hhru new urls this cycle (detail fetched)=%d", new_n)
    return out
