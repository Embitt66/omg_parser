"""jobwatch_db.py: the single SQLite store of jobwatch (profiles, keywords, company
registry, vacancies with a status machine, deliveries, seen state, agent audit log).

Everything runs through this one file:
  collectors (boards.py, monitor.py) -> CollectorState + insert_vacancy
  -> acp_worker.py (agent sessions through jobwatch_mcp.py) -> deliveries -> Telegram/Anytype

Design notes:
  - One file, WAL, several processes (board poller, Telegram monitor, agent worker) with
    short committed transactions; SQLite's busy_timeout serializes the writers.
  - Vacancy statuses:
        new -> matched -> agent_pending -> deliverable -> delivered
                                     |-> rejected | suppressed | agent_failed -> (retry)
    'matched' rows are hard-filter survivors waiting for an agent session; the worker
    also retries 'agent_failed' rows after agent_retry_at. origin='live' is the normal
    poller output; 'initial' is the first-run sample of a source (archived, not
    processed by default); 'matches' is the legacy import origin.
  - Company statuses: 'ok' | 'problematic' | 'blacklisted'. The pre-agent check only
    suppresses on an exact norm_key / domain match; fuzzy identity resolution is the
    agent's job, which then registers canonical names and aliases here.

Python 3.9+ (stdlib only), consistent with the rest of the repo.
"""
from __future__ import annotations

import json
import re
import sqlite3
import time
from pathlib import Path

from jobwatch_common import (BLACKLIST_FILE, KeywordFilter, MatchFilter, Profile, _compile,
                             load_lines, text_hash)

BASE = Path(__file__).resolve().parent
DB_PATH = BASE / "state" / "jobwatch.db"

# ------------------------------------------------------------------ statuses
V_NEW = "new"
V_MATCHED = "matched"
V_AGENT_PENDING = "agent_pending"
V_AGENT_FAILED = "agent_failed"
V_DELIVERABLE = "deliverable"
V_DELIVERED = "delivered"
V_REJECTED = "rejected"
V_SUPPRESSED = "suppressed"

C_OK = "ok"
C_PROBLEMATIC = "problematic"
C_BLACKLISTED = "blacklisted"

# ------------------------------------------------------------------ schema
SCHEMA = """
CREATE TABLE IF NOT EXISTS profiles (
  id            TEXT PRIMARY KEY,
  name          TEXT NOT NULL,
  tg_username   TEXT,
  tg_user_id    INTEGER,
  chat_id       INTEGER,
  preferences   TEXT,
  resume_path   TEXT,
  active        INTEGER NOT NULL DEFAULT 1,
  created_at    REAL NOT NULL,
  updated_at    REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS keywords (
  profile_id TEXT NOT NULL REFERENCES profiles(id),
  kind       TEXT NOT NULL CHECK (kind IN ('strong','niche','tech','negative')),
  pattern    TEXT NOT NULL,
  PRIMARY KEY (profile_id, kind, pattern)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS companies (
  id             INTEGER PRIMARY KEY,
  canonical_name TEXT NOT NULL,
  norm_key       TEXT NOT NULL,
  domain         TEXT,
  status         TEXT NOT NULL DEFAULT 'ok' CHECK (status IN ('ok','problematic','blacklisted')),
  reason         TEXT,
  evidence       TEXT,
  source         TEXT,
  created_at     REAL NOT NULL,
  updated_at     REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS companies_norm_key ON companies(norm_key);
CREATE UNIQUE INDEX IF NOT EXISTS companies_domain ON companies(domain) WHERE domain IS NOT NULL;

CREATE TABLE IF NOT EXISTS company_aliases (
  company_id INTEGER NOT NULL REFERENCES companies(id),
  alias      TEXT NOT NULL,
  norm_key   TEXT NOT NULL,
  PRIMARY KEY (company_id, alias)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS company_aliases_norm_key ON company_aliases(norm_key);

CREATE TABLE IF NOT EXISTS vacancies (
  id             INTEGER PRIMARY KEY,
  link           TEXT NOT NULL,
  source         TEXT,
  board          TEXT,
  title          TEXT,
  company        TEXT,
  company_id     INTEGER REFERENCES companies(id),
  pub_date       TEXT,
  location       TEXT,
  restrictions   TEXT,
  ru_ok          INTEGER,
  salary         TEXT,
  text           TEXT,
  dedupe_hash    TEXT,
  origin         TEXT NOT NULL DEFAULT 'live',
  status         TEXT NOT NULL DEFAULT 'new',
  verdict        TEXT,
  verdict_reason TEXT,
  warning        TEXT,
  message_text   TEXT,
  agent_attempts INTEGER NOT NULL DEFAULT 0,
  agent_retry_at REAL NOT NULL DEFAULT 0,
  last_error     TEXT,
  created_at     REAL NOT NULL,
  updated_at     REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS vacancies_link ON vacancies(link);
CREATE INDEX IF NOT EXISTS vacancies_status ON vacancies(status);
CREATE INDEX IF NOT EXISTS vacancies_company ON vacancies(company_id);

CREATE TABLE IF NOT EXISTS vacancy_profiles (
  vacancy_id INTEGER NOT NULL REFERENCES vacancies(id),
  profile_id TEXT NOT NULL REFERENCES profiles(id),
  keywords   TEXT,
  PRIMARY KEY (vacancy_id, profile_id)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS deliveries (
  vacancy_id    INTEGER NOT NULL REFERENCES vacancies(id),
  profile_id    TEXT NOT NULL DEFAULT '',
  destination   TEXT NOT NULL,
  status        TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','sent','failed')),
  attempts      INTEGER NOT NULL DEFAULT 0,
  retry_at      REAL NOT NULL DEFAULT 0,
  remote_id     TEXT,
  error         TEXT,
  message_text  TEXT,
  created_at    REAL NOT NULL,
  updated_at    REAL NOT NULL,
  PRIMARY KEY (vacancy_id, profile_id, destination)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS seen_urls (
  url     TEXT PRIMARY KEY,
  source  TEXT,
  ts      REAL,
  matched INTEGER
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS seen_texts (
  hash TEXT PRIMARY KEY,
  ts   REAL,
  link TEXT
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS board_meta (
  source     TEXT PRIMARY KEY,
  seeded     REAL,
  last_ok    REAL,
  last_err   TEXT,
  last_count INTEGER
) WITHOUT ROWID;

-- Telegram monitor (monitor.py) state
CREATE TABLE IF NOT EXISTS seen_msg (
  chat_id INTEGER NOT NULL,
  msg_id  INTEGER NOT NULL,
  ts      REAL,
  PRIMARY KEY (chat_id, msg_id)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS last_id (
  chat_id INTEGER PRIMARY KEY,
  msg_id  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS channel_state (
  key         TEXT PRIMARY KEY,
  chat_id     INTEGER,
  title       TEXT,
  status      TEXT,
  error       TEXT,
  retry_after REAL,
  updated     REAL
);

CREATE TABLE IF NOT EXISTS agent_log (
  id         INTEGER PRIMARY KEY,
  vacancy_id INTEGER,
  company_id INTEGER,
  event      TEXT,
  data       TEXT,
  ts         REAL NOT NULL
);
"""

COMPANY_ROW = "id, canonical_name, norm_key, domain, status, reason, evidence, source"


def connect(path: Path = DB_PATH, check_same_thread: bool = True) -> sqlite3.Connection:
    """Open (creating if needed) the store. check_same_thread=False is for the board
    poller, whose adapters run in asyncio.to_thread workers; access stays serialized
    because the loop thread only awaits the worker."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(str(path), timeout=30)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA busy_timeout=30000")
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript(SCHEMA)
    # lightweight in-place migration for DBs created before deliveries.message_text
    cols = {r[1] for r in db.execute("PRAGMA table_info(deliveries)")}
    if "message_text" not in cols:
        db.execute("ALTER TABLE deliveries ADD COLUMN message_text TEXT")
    db.commit()
    return db


# ------------------------------------------------------------------ companies
_LEGAL_FORMS = {
    "llc", "ltd", "limited", "gmbh", "mbh", "inc", "incorporated", "corp",
    "corporation", "co", "company", "sa", "ag", "bv", "nv", "plc", "pty",
    "srl", "spa", "ab", "as", "oy", "ooo", "ооо", "пао", "зao", "зао", "ао", "ип",
}


def company_norm_key(name: str) -> str:
    """Normalize a company name into the registry lookup key.

    Lowercase, ё→е, punctuation → space, legal-form tokens dropped. Intentionally
    conservative: only clearly legal forms are dropped, so distinct companies do
    not collapse into one key (a false pre-check match suppresses vacancies).
    """
    s = (name or "").lower().replace("ё", "е")
    s = re.sub(r"[\W_]+", " ", s, flags=re.UNICODE)
    tokens = [t for t in s.split() if t not in _LEGAL_FORMS]
    return " ".join(tokens)


# ATS platform domains never identify a company; the company is only a path slug there.
_ATS_DOMAINS = {
    "greenhouse.io", "lever.co", "workable.com", "smartrecruiters.com",
    "ashbyhq.com", "bamboohr.com", "recruitee.com", "teamtailor.com", "jobvite.com",
}

# Rough ru->en translit: the same company writes itself «Алабуга» in one feed
# and "Alabuga" in another, so registry lookups treat translit-equal keys as
# the same company. Still an exact match, just alphabet-insensitive.
_TRANSLIT = str.maketrans({
    "а": "a", "б": "b", "в": "v", "г": "g", "д": "d", "е": "e", "ё": "e", "ж": "zh",
    "з": "z", "и": "i", "й": "y", "к": "k", "л": "l", "м": "m", "н": "n", "о": "o",
    "п": "p", "р": "r", "с": "s", "т": "t", "у": "u", "ф": "f", "х": "h", "ц": "ts",
    "ч": "ch", "ш": "sh", "щ": "sch", "ъ": "", "ы": "y", "ь": "", "э": "e", "ю": "yu",
    "я": "ya",
})


def translit(s: str) -> str:
    return (s or "").translate(_TRANSLIT)


def domain_key(url: str) -> str:
    """Registrable-domain hint from a URL, or '' for ATS platforms / unparsable input.

    Naive last-two-labels heuristic (no public suffix list); only used as an
    additional exact-match hint, never for fuzzy decisions.
    """
    if not url:
        return ""
    m = re.match(r"(?:https?://)?(?:www\.)?([a-z0-9-]+(?:\.[a-z0-9-]+)+)", (url or "").lower())
    if not m:
        return ""
    host = m.group(1)
    if host in _ATS_DOMAINS or any(host.endswith("." + d) for d in _ATS_DOMAINS):
        return ""
    labels = host.split(".")
    return ".".join(labels[-2:]) if len(labels) >= 2 else host


def _find_translit(db, key: str):
    """Same word in the other alphabet: 'алабуга' vs 'alabuga'."""
    target = translit(key)
    if not target:
        return None
    for row in db.execute("SELECT id, norm_key FROM companies"):
        if translit(row["norm_key"]) == target:
            return db.execute("SELECT %s FROM companies WHERE id=?" % COMPANY_ROW,
                              (row["id"],)).fetchone()
    for row in db.execute("SELECT company_id, norm_key FROM company_aliases"):
        if translit(row["norm_key"]) == target:
            return db.execute("SELECT %s FROM companies WHERE id=?" % COMPANY_ROW,
                              (row["company_id"],)).fetchone()
    return None


def find_company(db, name: str = "", domain: str = "") -> dict:
    """Exact-match pre-check: {'found': bool, 'via': ..., 'company': {...}}.

    Matches the normalized key (company or alias, including translit-equality
    between alphabets) or the domain. Everything else stays ambiguous and is
    left for the agent to resolve.
    """
    key = company_norm_key(name)
    dom = domain_key(domain) or (domain or "").lower().strip()
    if not key and not dom:
        return {"found": False, "via": None, "company": None}
    if key:
        row = db.execute("SELECT %s FROM companies WHERE norm_key=?" % COMPANY_ROW,
                         (key,)).fetchone()
        if row is None:
            row = db.execute(
                "SELECT c.id, c.canonical_name, c.norm_key, c.domain, c.status, c.reason, "
                "c.evidence, c.source FROM company_aliases a "
                "JOIN companies c ON c.id=a.company_id WHERE a.norm_key=?", (key,)).fetchone()
        if row is None:
            row = _find_translit(db, key)
        if row is not None:
            return {"found": True, "via": "norm_key", "company": dict(row)}
    if dom:
        row = db.execute("SELECT %s FROM companies WHERE domain=?" % COMPANY_ROW,
                         (dom,)).fetchone()
        if row is not None:
            return {"found": True, "via": "domain", "company": dict(row)}
    return {"found": False, "via": None, "company": None}


def upsert_company(db, canonical_name: str = "", domain: str = "", status: str = "",
                   reason: str = "", evidence: str = "", source: str = "",
                   aliases=None) -> int:
    """Create the company if absent; fill the domain and aliases when safe.

    An explicit status argument always wins (used by the agent and manual edits);
    passing '' leaves the current status alone, so re-running a migration never
    downgrades something the agent set later.
    """
    now = time.time()
    key = company_norm_key(canonical_name)
    dom = domain_key(domain) if domain else ""
    if not key and not dom:
        raise ValueError("company needs a name or a domain")
    row = None
    if key:
        row = db.execute("SELECT id FROM companies WHERE norm_key=?", (key,)).fetchone()
    if row is None:
        if key:
            # a distinct name is given: never silently merge with the domain's
            # owner, and never steal a domain another company already owns
            if dom and db.execute("SELECT 1 FROM companies WHERE domain=?", (dom,)).fetchone():
                dom = ""
        else:
            # identified purely by its domain
            row = db.execute("SELECT id FROM companies WHERE domain=?", (dom,)).fetchone()
    if row is None:
        db.execute("INSERT INTO companies (canonical_name, norm_key, domain, status, reason,"
                   " evidence, source, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                   (canonical_name or dom, key, dom or None, status or C_OK, reason, evidence,
                    source, now, now))
        cid = db.execute("SELECT last_insert_rowid()").fetchone()[0]
    else:
        cid = row["id"]
        taken = dom and db.execute("SELECT 1 FROM companies WHERE domain=? AND id<>?",
                                   (dom, cid)).fetchone()
        if dom and not taken:
            db.execute("UPDATE companies SET domain=?, updated_at=? WHERE id=?", (dom, now, cid))
    if status:
        db.execute("UPDATE companies SET status=?, reason=?, evidence=?, source=?, "
                   "updated_at=? WHERE id=?", (status, reason, evidence, source, now, cid))
    for alias in (aliases or []):
        akey = company_norm_key(alias)
        if akey and akey != key:
            db.execute("INSERT OR IGNORE INTO company_aliases VALUES (?,?,?)", (cid, alias, akey))
    db.commit()
    return cid


def add_company_alias(db, company_id: int, alias: str) -> bool:
    key = company_norm_key(alias)
    if not key:
        return False
    row = db.execute("SELECT norm_key FROM companies WHERE id=?", (company_id,)).fetchone()
    if row is not None and row["norm_key"] == key:
        return False        # the canonical spelling itself, not an alias
    cur = db.execute("INSERT OR IGNORE INTO company_aliases VALUES (?,?,?)",
                     (company_id, alias, key))
    db.commit()
    return cur.rowcount > 0


def set_company_status(db, company_id: int, status: str, reason: str = "",
                       evidence: str = "", source: str = "") -> None:
    db.execute("UPDATE companies SET status=?, reason=?, evidence=?, source=?, updated_at=? "
               "WHERE id=?", (status, reason, evidence, source, time.time(), company_id))
    db.commit()


def log_agent(db, event: str, vacancy_id: int = 0, company_id: int = 0, data: str = "") -> None:
    db.execute("INSERT INTO agent_log (vacancy_id, company_id, event, data, ts) "
               "VALUES (?,?,?,?,?)", (vacancy_id, company_id, event, data, time.time()))
    db.commit()


# ------------------------------------------------------------------ vacancies
def dedupe_hash(title: str, company: str, text: str) -> str:
    """Same shape as boards.dedupe_hash: title|company|body (header stripped)."""
    body = (text or "").split("\n\n", 1)[-1]
    return text_hash("%s|%s|%s" % (title, company, body[:3000].lower()))


def insert_vacancy(db, rec: dict, origin: str = "live") -> tuple:
    """Insert a normalized collector record (the shape every adapter in boards.py and
    jobwatch_common.build_record emits: link, title, company, text, ...). Returns (id, created).

    Idempotent by link. Links a company_id only on an exact registry match, and
    suppresses the vacancy right away when that company is blacklisted.
    """
    now = time.time()
    link = str(rec.get("link") or "")
    if not link:
        raise ValueError("record without a link")
    existing = db.execute("SELECT id FROM vacancies WHERE link=?", (link,)).fetchone()
    if existing is not None:
        return existing["id"], False
    company_name = str(rec.get("company") or "")
    comp = find_company(db, company_name, rec.get("link") or "")
    company_id = comp["company"]["id"] if comp["found"] else None
    status = V_SUPPRESSED if (comp["found"] and comp["company"]["status"] == C_BLACKLISTED) \
        else V_MATCHED
    text = str(rec.get("text") or "")
    db.execute(
        "INSERT INTO vacancies (link, source, board, title, company, company_id, pub_date,"
        " location, restrictions, ru_ok, salary, text, dedupe_hash, origin, status,"
        " created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (link, rec.get("source") or "", rec.get("channel") or rec.get("board") or "",
         rec.get("title") or "", company_name, company_id, rec.get("date") or "",
         rec.get("location") or "", rec.get("restrictions") or "",
         None if rec.get("ru_ok") is None else int(bool(rec.get("ru_ok"))),
         rec.get("salary") or "", text,
         dedupe_hash(rec.get("title") or "", company_name, text),
         origin, status, now, now))
    vid = db.execute("SELECT last_insert_rowid()").fetchone()[0]
    if status == V_SUPPRESSED:
        log_agent(db, "suppressed_on_import", vacancy_id=vid, company_id=company_id,
                  data="blacklisted company matched at import")
    db.commit()
    return vid, True


def mark_vacancy_profiles(db, vacancy_id: int, profile_ids, keywords=None) -> int:
    n = 0
    for pid in profile_ids:
        if db.execute("SELECT 1 FROM profiles WHERE id=?", (pid,)).fetchone() is None:
            continue
        cur = db.execute("INSERT OR IGNORE INTO vacancy_profiles VALUES (?,?,?)",
                         (vacancy_id, pid, json.dumps(keywords or [], ensure_ascii=False)))
        n += cur.rowcount
    db.commit()
    return n


def set_vacancy_status(db, vacancy_id: int, status: str, verdict: str = None,
                       verdict_reason: str = None, warning: str = None,
                       message_text: str = None, last_error: str = None,
                       bump_attempts: bool = False, retry_in: float = 0.0) -> None:
    fields = {"status": status, "updated_at": time.time()}
    for key, value in (("verdict", verdict), ("verdict_reason", verdict_reason),
                       ("warning", warning), ("message_text", message_text),
                       ("last_error", last_error)):
        if value is not None:
            fields[key] = value
    if bump_attempts:
        db.execute("UPDATE vacancies SET agent_attempts=agent_attempts+1 WHERE id=?",
                   (vacancy_id,))
    if retry_in:
        fields["agent_retry_at"] = time.time() + retry_in
    sets = ", ".join("%s=?" % k for k in fields)
    db.execute("UPDATE vacancies SET %s WHERE id=?" % sets, list(fields.values()) + [vacancy_id])
    db.commit()


def pending_agent_vacancies(db, limit: int = 10, include_origins=("live", "matches")) -> list:
    """Hard-filter survivors ready for an agent session (oldest first), plus
    retriable agent_failed rows whose backoff has elapsed."""
    marks = ",".join("?" for _ in include_origins)
    rows = db.execute(
        "SELECT * FROM vacancies WHERE ((status=? AND origin IN (%s)) OR "
        "(status=? AND agent_retry_at<=?)) ORDER BY created_at LIMIT ?" % marks,
        [V_MATCHED] + list(include_origins) + [V_AGENT_FAILED, time.time(), limit]).fetchall()
    return [dict(r) for r in rows]


def get_vacancy(db, vacancy_id: int) -> dict:
    row = db.execute("SELECT * FROM vacancies WHERE id=?", (vacancy_id,)).fetchone()
    return dict(row) if row is not None else {}


# ------------------------------------------------------------------ deliveries
def enqueue_delivery(db, vacancy_id: int, profile_id: str, destination: str,
                     message_text: str = "") -> bool:
    """Create the delivery row; on an existing unsent row without text, fill it
    (set_verdict enqueues first, deliver provides the text afterwards — also for a row
    whose earlier tries failed for that very reason)."""
    cur = db.execute("INSERT OR IGNORE INTO deliveries (vacancy_id, profile_id, destination,"
                     " status, message_text, created_at, updated_at) VALUES (?,?,?,'pending',?,?,?)",
                     (vacancy_id, profile_id or "", destination, message_text,
                      time.time(), time.time()))
    created = cur.rowcount > 0
    if not created and message_text:
        db.execute("UPDATE deliveries SET message_text=?, updated_at=? "
                   "WHERE vacancy_id=? AND profile_id=? AND destination=? "
                   "AND status IN ('pending','failed') "
                   "AND (message_text IS NULL OR message_text='')",
                   (message_text, time.time(), vacancy_id, profile_id or "", destination))
    db.commit()
    return created


def pending_deliveries(db, limit: int = 50) -> list:
    """Everything due for a (re)try: rows never attempted plus failed rows whose backoff
    has elapsed. 'failed' means "the last attempt failed", it is not a terminal state."""
    rows = db.execute(
        "SELECT d.*, v.title, v.warning, v.link, v.company, v.salary, v.location, "
        "v.pub_date, v.text AS vacancy_body, v.message_text AS vacancy_text "
        "FROM deliveries d JOIN vacancies v ON v.id=d.vacancy_id "
        "WHERE d.status IN ('pending','failed') AND d.retry_at<=? "
        "ORDER BY d.created_at LIMIT ?",
        (time.time(), limit)).fetchall()
    return [dict(r) for r in rows]


def record_delivery_result(db, vacancy_id: int, profile_id: str, destination: str,
                           ok: bool, remote_id: str = "", error: str = "") -> None:
    """Record one attempt. A failure sets status='failed' and schedules the next try
    with the backoff 30s * 2^attempts capped at 1h; pending_deliveries picks the row
    up again once retry_at has passed."""
    row = db.execute("SELECT attempts FROM deliveries WHERE vacancy_id=? AND profile_id=? "
                     "AND destination=?", (vacancy_id, profile_id or "", destination)).fetchone()
    if row is None:
        return
    if ok:
        db.execute("UPDATE deliveries SET status='sent', remote_id=?, error=NULL, "
                   "updated_at=? WHERE vacancy_id=? AND profile_id=? AND destination=?",
                   (remote_id, time.time(), vacancy_id, profile_id or "", destination))
    else:
        attempts = row["attempts"] + 1
        delay = min(30 * 2 ** min(attempts, 10), 3600)
        db.execute("UPDATE deliveries SET status='failed', attempts=?, retry_at=?, error=?, "
                   "updated_at=? WHERE vacancy_id=? AND profile_id=? AND destination=?",
                   (attempts, time.time() + delay, error, time.time(),
                    vacancy_id, profile_id or "", destination))
    db.commit()


# ------------------------------------------------------------------ collector state
class CollectorState:
    """Seen-state shared by the collectors (boards.py, monitor.py) on a jobwatch.db
    connection. Every method commits: the poller, the Telegram monitor and the agent
    worker are separate processes, and an open write transaction would block them.

    Boards: seeded / url_seen / mark_url / finish_source.
    Monitor: msg_seen / mark_msg / get_last_id / set_last_id / channel state.
    Shared: text_seen / mark_text (seen_texts is one table, so the same text posted on
    a board and in a Telegram channel is stored once).
    """

    def __init__(self, db: sqlite3.Connection):
        self.db = db

    # -- boards
    def seeded(self, source: str) -> bool:
        row = self.db.execute("SELECT seeded FROM board_meta WHERE source=?", (source,)).fetchone()
        return row is not None and row[0] is not None

    def url_seen(self, url: str) -> bool:
        return self.db.execute("SELECT 1 FROM seen_urls WHERE url=?", (url,)).fetchone() is not None

    def finish_source(self, source: str, ok: bool, count: int = 0, err: str | None = None,
                      seed: bool = False) -> None:
        """Record one poll of a source. A failed fetch never seeds a source and never
        un-seeds one; only a successful poll with seed=True does."""
        row = self.db.execute("SELECT seeded FROM board_meta WHERE source=?", (source,)).fetchone()
        seeded = (row[0] if row else None) or (time.time() if seed else None)
        if ok:
            self.db.execute("INSERT INTO board_meta VALUES (?,?,?,?,?) ON CONFLICT(source) DO UPDATE SET "
                            "seeded=excluded.seeded, last_ok=excluded.last_ok, last_err=NULL, last_count=excluded.last_count",
                            (source, seeded, time.time(), None, count))
        else:
            self.db.execute("INSERT INTO board_meta (source, seeded, last_err) VALUES (?,?,?) ON CONFLICT(source) DO UPDATE SET last_err=excluded.last_err",
                            (source, seeded, (err or "")[:300]))
        self.db.commit()

    # -- shared text dedupe
    def text_seen(self, h: str) -> bool:
        return self.db.execute("SELECT 1 FROM seen_texts WHERE hash=?", (h,)).fetchone() is not None

    def mark_text(self, h: str, link: str = "") -> None:
        self.db.execute("INSERT OR IGNORE INTO seen_texts VALUES (?,?,?)", (h, time.time(), link))
        self.db.commit()

    def mark_url(self, url: str, source: str, h: str = "", matched: bool = False) -> None:
        """Mark a board URL as processed; a matched URL also registers its text hash."""
        self.db.execute("INSERT OR IGNORE INTO seen_urls VALUES (?,?,?,?)",
                        (url, source, time.time(), int(matched)))
        if matched:
            self.db.execute("INSERT OR IGNORE INTO seen_texts VALUES (?,?,?)", (h, time.time(), url))
        self.db.commit()

    # -- Telegram monitor
    def msg_seen(self, chat_id: int, msg_id: int) -> bool:
        return self.db.execute("SELECT 1 FROM seen_msg WHERE chat_id=? AND msg_id=?",
                               (chat_id, msg_id)).fetchone() is not None

    def mark_msg(self, chat_id: int, msg_id: int) -> None:
        self.db.execute("INSERT OR IGNORE INTO seen_msg VALUES (?,?,?)", (chat_id, msg_id, time.time()))
        self.db.commit()

    def get_last_id(self, chat_id: int) -> int | None:
        r = self.db.execute("SELECT msg_id FROM last_id WHERE chat_id=?", (chat_id,)).fetchone()
        return r[0] if r else None

    def set_last_id(self, chat_id: int, msg_id: int) -> None:
        self.db.execute("""INSERT INTO last_id VALUES (?,?) ON CONFLICT(chat_id)
                           DO UPDATE SET msg_id=MAX(msg_id, excluded.msg_id)""", (chat_id, msg_id))
        self.db.commit()

    def channel(self, key: str):
        return self.db.execute("SELECT chat_id,title,status,error,retry_after FROM channel_state WHERE key=?",
                               (key,)).fetchone()

    def username_ids(self) -> dict[int, str]:
        """chat_id -> username for channels.txt entries we have joined/resolved."""
        return {cid: key.split(":", 1)[1] for key, cid in
                self.db.execute("SELECT key, chat_id FROM channel_state WHERE key LIKE 'username:%' AND chat_id IS NOT NULL")}

    def set_channel(self, key: str, chat_id=None, title=None, status=None, error=None, retry_after=None):
        self.db.execute("""INSERT INTO channel_state VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(key) DO UPDATE SET chat_id=COALESCE(excluded.chat_id, chat_id),
            title=COALESCE(excluded.title, title), status=excluded.status, error=excluded.error,
            retry_after=excluded.retry_after, updated=excluded.updated""",
                        (key, chat_id, title, status, error, retry_after, time.time()))
        self.db.commit()


# ------------------------------------------------------------------ filters
def load_filters(db) -> MatchFilter:
    """Build the same MatchFilter the file-based pipeline uses, but from the DB.

    Reuses jobwatch_common._compile so matching semantics (word boundaries,
    regex, case-insensitivity) are byte-identical to the current hard filter.
    """
    profiles = []
    for row in db.execute("SELECT * FROM profiles WHERE active=1 ORDER BY id"):
        patterns = {"strong": [], "niche": [], "tech": [], "negative": []}
        for k in db.execute("SELECT kind, pattern FROM keywords WHERE profile_id=? "
                            "ORDER BY kind, pattern", (row["id"],)):
            patterns.setdefault(k["kind"], []).append(k["pattern"])
        flt = KeywordFilter(profile_id=row["id"])
        flt.strong = [(p, _compile(p)) for p in patterns["strong"]]
        flt.niche = [(p, _compile(p)) for p in patterns["niche"]]
        flt.tech = [(p, _compile(p)) for p in patterns["tech"]]
        flt.negative = [(p, _compile(p)) for p in patterns["negative"]]
        profiles.append(Profile(id=row["id"], name=row["name"],
                                 telegram=row["tg_username"], filter=flt))
    mf = MatchFilter()
    mf.profiles = profiles
    return mf


# ------------------------------------------------------------------ config sync
def sync_profiles(db, profiles: list) -> dict:
    """Mirror the file-based profiles (profiles.json + keywords_*.txt, i.e.
    MatchFilter.profiles) into the DB the agent reads through get_profile.

    Upsert by id. chat_id, preferences, resume_path and active belong to the
    operator/agent and are never touched here. Keywords are replaced per profile, so a
    pattern removed from a file disappears from the DB as well."""
    now = time.time()
    out = {"profiles": 0, "keywords": 0}
    for p in profiles:
        db.execute(
            "INSERT INTO profiles (id, name, tg_username, created_at, updated_at) VALUES (?,?,?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET name=excluded.name, "
            "tg_username=COALESCE(excluded.tg_username, tg_username), updated_at=excluded.updated_at",
            (p.id, p.name, p.telegram, now, now))
        out["profiles"] += 1
        db.execute("DELETE FROM keywords WHERE profile_id=?", (p.id,))
        for kind, pats in (("strong", p.filter.strong), ("niche", p.filter.niche),
                           ("tech", p.filter.tech), ("negative", p.filter.negative)):
            db.executemany("INSERT OR IGNORE INTO keywords VALUES (?,?,?)",
                           [(p.id, kind, pat) for pat, _rx in pats])
            out["keywords"] += len(pats)
    db.commit()
    return out


def sync_blacklist(db, names) -> int:
    """Blacklist every employer name of employer_blacklist.txt in the company registry.
    Idempotent; spelling variants collapse through find_company (norm key, aliases,
    ru<->en translit). The file wins over an 'ok' the agent may have recorded."""
    changed = 0
    for name in names:
        hit = find_company(db, name)
        if hit["found"]:
            if hit["company"]["status"] != C_BLACKLISTED:
                set_company_status(db, hit["company"]["id"], C_BLACKLISTED,
                                   reason="employer_blacklist.txt", source="config")
                changed += 1
        else:
            upsert_company(db, canonical_name=name, status=C_BLACKLISTED,
                           reason="employer_blacklist.txt", source="config")
            changed += 1
    return changed


def sync_config(db, flt: MatchFilter, blacklist_file: Path = BLACKLIST_FILE) -> dict:
    """Mirror profiles.json + keywords_*.txt (flt.profiles) and employer_blacklist.txt
    into the DB. The collectors call it every cycle, so the agent's get_profile and
    the pre-agent blacklist check always see the files as they are now."""
    out = sync_profiles(db, flt.profiles)
    out["blacklisted"] = sync_blacklist(db, load_lines(blacklist_file))
    return out
