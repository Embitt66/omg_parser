"""Shared helpers for the jobwatch Telegram job-vacancy monitor."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import sqlite3
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

BASE = Path(__file__).resolve().parent
SESSION_DIR = BASE / "session"
SESSION_PATH = SESSION_DIR / "jobwatch"          # Telethon appends ".session"
LOGIN_STATE = SESSION_DIR / "login_state.json"
STATE_DIR = BASE / "state"
SEEN_DB = STATE_DIR / "seen.sqlite"
LOG_DIR = BASE / "logs"
CHANNELS_FILE = BASE / "channels.txt"
KEYWORDS_FILE = BASE / "keywords.txt"            # legacy single list (used only if strong file missing)
KEYWORDS_STRONG_FILE = BASE / "keywords_strong.txt"
KEYWORDS_NICHE_FILE = BASE / "keywords_niche.txt"
KEYWORDS_TECH_FILE = BASE / "keywords_tech.txt"
NEGATIVE_FILE = BASE / "negative.txt"
PROFILES_FILE = BASE / "profiles.json"
DEFAULT_PROFILE_ID = "evgeniy"
MATCHES_FILE = BASE / "matches.jsonl"
TELEGRAM_ENV = BASE / "telegram.env"
WEBHOOK_ENV = BASE / "webhook.env"
JOBWATCH_ENV = BASE / "jobwatch.env"
WEBHOOK_FAILED = STATE_DIR / "webhook_failed.jsonl"

# Keep the device fingerprint identical between login and the monitor so
# Telegram sees one stable "device" for this session.
CLIENT_KW = dict(
    device_model="jobwatch-box",
    system_version="Linux",
    app_version="jobwatch 1.0",
    lang_code="ru",
    system_lang_code="ru",
)

log = logging.getLogger("jobwatch")


# --------------------------------------------------------------------- env
def load_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        k, v = line.split("=", 1)
        v = v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
            v = v[1:-1]
        out[k.strip()] = v
    return out


def telegram_config() -> tuple[int, str, str]:
    env = load_env_file(TELEGRAM_ENV)
    env.update({k: v for k, v in os.environ.items() if k.startswith("TG_")})
    try:
        api_id = int(env["TG_API_ID"])
        api_hash = env["TG_API_HASH"]
    except (KeyError, ValueError):
        raise SystemExit(f"ERROR: TG_API_ID / TG_API_HASH missing in {TELEGRAM_ENV}")
    phone = re.sub(r"[^\d+]", "", env.get("TG_PHONE", ""))
    return api_id, api_hash, phone


def make_client(session_path: Path | str = SESSION_PATH):
    from telethon import TelegramClient

    api_id, api_hash, _ = telegram_config()
    SESSION_DIR.mkdir(mode=0o700, exist_ok=True)
    os.chmod(SESSION_DIR, 0o700)
    transport = transport_mode()
    kw = {}
    if transport == "http":
        from tg_transport import ConnectionHttpPool
        kw["connection"] = ConnectionHttpPool
    client = TelegramClient(str(session_path), api_id, api_hash, flood_sleep_threshold=120,
                            connection_retries=10, retry_delay=5, auto_reconnect=True,
                            **kw, **CLIENT_KW)
    if transport == "http":
        _attach_long_poll(client)
    return client


def transport_mode() -> str:
    """TG_TRANSPORT=http (default; MTProto over HTTP port 80, needed on this box
    because raw TCP to Telegram is intercepted) or tcp (Telethon default)."""
    env = load_env_file(JOBWATCH_ENV)
    return (os.environ.get("TG_TRANSPORT") or env.get("TG_TRANSPORT") or "http").lower()


def _attach_long_poll(client) -> None:
    from tg_transport import http_long_poll
    orig_connect, orig_disconnect = client.connect, client.disconnect

    async def connect(*a, **k):
        t = getattr(client, "_jw_poll", None)
        if t is None or t.done():
            client._jw_poll = asyncio.get_running_loop().create_task(http_long_poll(client))
        return await orig_connect(*a, **k)

    def disconnect(*a, **k):
        t = getattr(client, "_jw_poll", None)
        if t is not None:
            t.cancel()
        return orig_disconnect(*a, **k)

    client.connect, client.disconnect = connect, disconnect


def secure_session_files() -> None:
    for p in SESSION_DIR.glob("*"):
        try:
            os.chmod(p, 0o600)
        except OSError:
            pass


# ---------------------------------------------------------------- channels
@dataclass(frozen=True)
class ChannelRef:
    raw: str
    kind: str            # "username" | "invite"
    value: str           # username (lowercase) or invite hash

    @property
    def key(self) -> str:
        return f"{self.kind}:{self.value}"


_TME = re.compile(r"^(?:https?://)?(?:www\.)?(?:t|telegram)\.(?:me|dog)/(.+)$", re.I)


def parse_channel_line(line: str) -> ChannelRef | None:
    line = line.split(" #", 1)[0].split("\t#", 1)[0].strip()
    if not line or line.startswith("#"):
        return None
    m = _TME.match(line)
    if m:
        rest = m.group(1).strip("/")
        rest = rest.split("?", 1)[0]
        parts = rest.split("/")
        if parts[0] == "s" and len(parts) > 1:
            parts = parts[1:]
        if parts[0].startswith("+"):
            return ChannelRef(line, "invite", parts[0][1:])
        if parts[0] == "joinchat" and len(parts) > 1:
            return ChannelRef(line, "invite", parts[1])
        name = parts[0]
    else:
        name = line.lstrip("@")
    if not re.fullmatch(r"[A-Za-z0-9_]{4,32}", name):
        log.warning("channels.txt: cannot parse %r, skipped", line)
        return None
    return ChannelRef(line, "username", name.lower())


def load_channels(path: Path = CHANNELS_FILE) -> list[ChannelRef]:
    if not path.exists():
        return []
    seen, out = set(), []
    for raw in path.read_text(encoding="utf-8").splitlines():
        ref = parse_channel_line(raw)
        if ref and ref.key not in seen:
            seen.add(ref.key)
            out.append(ref)
    return out


# ------------------------------------------------------------------ filter
def _compile(pattern: str) -> re.Pattern:
    # Patterns that begin with a letter/digit get a left word boundary so that
    # e.g. "rust" does not fire on "trust" and "qt" not on "aqt". The right side
    # is left open so prefixes like "кошел" match "кошелёк"/"кошельки".
    p = pattern
    if p and (p[0].isalnum() or p[0] == "_"):
        p = r"(?<!\w)" + p
    return re.compile(p, re.IGNORECASE | re.UNICODE)


def load_patterns(path: Path) -> list[tuple[str, re.Pattern]]:
    out = []
    if not path.exists():
        return out
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.rstrip("\n")
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        pat = line.strip()
        try:
            out.append((pat, _compile(pat)))
        except re.error as e:
            log.warning("bad regex %r in %s: %s", pat, path.name, e)
    return out


@dataclass
class KeywordFilter:
    """Single-profile filter: match = no negative AND (any strong OR (any niche AND any tech)).
    Falls back to legacy keywords.txt (any hit = match) if keywords_strong.txt is missing."""
    strong: list = field(default_factory=list)
    niche: list = field(default_factory=list)
    tech: list = field(default_factory=list)
    negative: list = field(default_factory=list)
    _mtimes: tuple = ()
    profile_id: str = DEFAULT_PROFILE_ID
    strong_file: Path = KEYWORDS_STRONG_FILE
    niche_file: Path = KEYWORDS_NICHE_FILE
    tech_file: Path = KEYWORDS_TECH_FILE
    negative_file: Path = NEGATIVE_FILE
    legacy_file: Path = KEYWORDS_FILE

    @property
    def positive(self):  # backwards compat
        return self.strong

    def _files(self) -> tuple[Path, ...]:
        return (self.strong_file, self.niche_file, self.tech_file, self.legacy_file, self.negative_file)

    @classmethod
    def from_files(cls) -> "KeywordFilter":
        f = cls()
        f.reload(force=True)
        return f

    @classmethod
    def from_paths(cls, *, profile_id: str, strong: Path, niche: Path, tech: Path,
                   negative: Path, legacy: Path | None = None) -> "KeywordFilter":
        f = cls(profile_id=profile_id, strong_file=Path(strong), niche_file=Path(niche),
                tech_file=Path(tech), negative_file=Path(negative),
                legacy_file=Path(legacy) if legacy else KEYWORDS_FILE)
        f.reload(force=True)
        return f

    def _stamp(self):
        return tuple(p.stat().st_mtime if p.exists() else 0 for p in self._files())

    def reload(self, force: bool = False) -> bool:
        stamp = self._stamp()
        if not force and stamp == self._mtimes:
            return False
        if self.strong_file.exists():
            self.strong = load_patterns(self.strong_file)
            self.niche = load_patterns(self.niche_file)
            self.tech = load_patterns(self.tech_file)
        else:
            self.strong, self.niche, self.tech = load_patterns(self.legacy_file), [], []
        self.negative = load_patterns(self.negative_file)
        self._mtimes = stamp
        log.info("filter %s loaded: %d strong, %d niche (+%d tech), %d negative",
                 self.profile_id, len(self.strong), len(self.niche), len(self.tech), len(self.negative))
        return True

    def check(self, text: str) -> tuple[bool, list[str], list[str]]:
        """Returns (is_match, matched_keywords, matched_negative)."""
        if not text:
            return False, [], []
        neg = [p for p, rx in self.negative if rx.search(text)]
        strong = [p for p, rx in self.strong if rx.search(text)]
        niche = [p for p, rx in self.niche if rx.search(text)]
        tech = [p for p, rx in self.tech if rx.search(text)] if niche else []
        ok = (bool(strong) or (bool(niche) and bool(tech))) and not neg
        kws = list(dict.fromkeys(strong + (niche + tech if (niche and tech) else [])))
        return ok, kws, neg

    def check_profiles(self, text: str) -> tuple[bool, list[str], list[str], list[str]]:
        """Like check(), plus the list of matching profile ids (this filter's id or empty)."""
        ok, kws, neg = self.check(text)
        return ok, kws, neg, [self.profile_id] if ok else []

    def board_check(self, text: str, header: str) -> tuple[bool, list[str]]:
        """Boards: negative on the full text; strong anywhere; niche+tech only in the header."""
        if not text or any(rx.search(text) for _p, rx in self.negative):
            return False, []
        strong = [p for p, rx in self.strong if rx.search(text)]
        niche = [p for p, rx in self.niche if rx.search(header)]
        tech = [p for p, rx in self.tech if rx.search(header)] if niche else []
        ok = bool(strong) or (bool(niche) and bool(tech))
        return ok, list(dict.fromkeys(strong + (niche + tech if niche and tech else [])))


def _abs_from_base(p: str | Path) -> Path:
    path = Path(p)
    return path if path.is_absolute() else BASE / path


@dataclass
class Profile:
    id: str
    name: str
    telegram: str | None
    reported: Path
    filter: KeywordFilter


def _default_profiles() -> list[Profile]:
    flt = KeywordFilter.from_files()
    flt.profile_id = DEFAULT_PROFILE_ID
    return [Profile(id=DEFAULT_PROFILE_ID, name="Евгений", telegram=None,
                    reported=BASE / "reported.jsonl", filter=flt)]


def load_profile_configs() -> list[Profile]:
    """Load profiles.json; fall back to a single Evgeniy profile from the historical keyword files."""
    if not PROFILES_FILE.exists():
        return _default_profiles()
    try:
        data = json.loads(PROFILES_FILE.read_text(encoding="utf-8"))
        rows = data.get("profiles") or []
    except Exception as e:
        log.error("cannot read %s: %r; falling back to default evgeniy profile", PROFILES_FILE.name, e)
        return _default_profiles()
    out: list[Profile] = []
    seen: set[str] = set()
    for row in rows:
        pid = str(row.get("id") or "").strip()
        if not pid or pid in seen:
            continue
        seen.add(pid)
        default_reported = "reported.jsonl" if pid == DEFAULT_PROFILE_ID else f"reported_{pid}.jsonl"
        flt = KeywordFilter(
            profile_id=pid,
            strong_file=_abs_from_base(row.get("keywords_strong") or KEYWORDS_STRONG_FILE),
            niche_file=_abs_from_base(row.get("keywords_niche") or KEYWORDS_NICHE_FILE),
            tech_file=_abs_from_base(row.get("keywords_tech") or KEYWORDS_TECH_FILE),
            negative_file=_abs_from_base(row.get("negative") or NEGATIVE_FILE),
        )
        tg = (row.get("telegram") or "").lstrip("@").strip() or None
        out.append(Profile(
            id=pid,
            name=str(row.get("name") or pid),
            telegram=tg,
            reported=_abs_from_base(row.get("reported") or default_reported),
            filter=flt,
        ))
    return out or _default_profiles()


@dataclass
class MatchFilter:
    """Union of per-profile KeywordFilters.

    check() is the union prefilter (a post matches if ANY profile matches).
    check_profiles() also returns which profile ids matched, so callers can tag the record.
    """
    profiles: list[Profile] = field(default_factory=list)
    _config_mtime: float = 0.0

    @classmethod
    def from_files(cls) -> "MatchFilter":
        f = cls()
        f.reload(force=True)
        return f

    def reload(self, force: bool = False) -> bool:
        cfg_mtime = PROFILES_FILE.stat().st_mtime if PROFILES_FILE.exists() else 0.0
        if force or cfg_mtime != self._config_mtime or not self.profiles:
            self.profiles = load_profile_configs()
            self._config_mtime = cfg_mtime
            changed = True
        else:
            changed = False
        for p in self.profiles:
            if p.filter.reload(force=force):
                changed = True
        return changed

    def check(self, text: str) -> tuple[bool, list[str], list[str]]:
        ok, kws, neg, _profiles = self.check_profiles(text)
        return ok, kws, neg

    def check_profiles(self, text: str) -> tuple[bool, list[str], list[str], list[str]]:
        """Returns (is_match, union keywords, union negatives that fired, matching profile ids)."""
        if not text:
            return False, [], [], []
        kws: list[str] = []
        neg: list[str] = []
        ids: list[str] = []
        for p in self.profiles:
            ok, pk, pn = p.filter.check(text)
            if pn:
                neg.extend(pn)
            if ok:
                ids.append(p.id)
                kws.extend(pk)
        return bool(ids), list(dict.fromkeys(kws)), list(dict.fromkeys(neg)), ids

    def board_check(self, text: str, header: str) -> tuple[bool, list[str], list[str]]:
        """Union of per-profile board checks. Returns (ok, keywords, profile ids)."""
        kws: list[str] = []
        ids: list[str] = []
        for p in self.profiles:
            ok, pk = p.filter.board_check(text, header)
            if ok:
                ids.append(p.id)
                kws.extend(pk)
        return bool(ids), list(dict.fromkeys(kws)), ids

    def profile(self, pid: str) -> Profile | None:
        for p in self.profiles:
            if p.id == pid:
                return p
        return None


def snapshot_session(src: Path, dst: Path) -> None:
    """Copy a Telethon sqlite session via the backup API (safe while the monitor has the live file open)."""
    dst.parent.mkdir(mode=0o700, exist_ok=True)
    for p in dst.parent.glob(dst.name + "*"):
        p.unlink(missing_ok=True)
    s = sqlite3.connect(f"file:{src}?mode=ro", uri=True, timeout=30)
    d = sqlite3.connect(str(dst))
    with d:
        s.backup(d)
    s.close()
    d.close()
    dst.chmod(0o600)


def cleanup_session_snapshot(dst: Path) -> None:
    for p in dst.parent.glob(dst.name + "*"):
        p.unlink(missing_ok=True)


def load_reported_links(path: Path) -> set[str]:
    links: set[str] = set()
    if not path.exists():
        return links
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            link = rec.get("link")
            if link:
                links.add(str(link))
    return links


def append_reported(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def text_hash(text: str) -> str:
    norm = re.sub(r"https?://\S+", "", text.lower())
    norm = re.sub(r"[\W_]+", " ", norm).strip()
    return hashlib.sha1(norm.encode("utf-8")).hexdigest()


# ------------------------------------------------------------------- state
class State:
    def __init__(self, path: Path = SEEN_DB):
        STATE_DIR.mkdir(mode=0o700, exist_ok=True)
        self.db = sqlite3.connect(str(path), timeout=30)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS seen_msg (chat_id INTEGER, msg_id INTEGER, ts REAL,
            PRIMARY KEY (chat_id, msg_id));
        CREATE TABLE IF NOT EXISTS seen_text (hash TEXT PRIMARY KEY, ts REAL, link TEXT);
        CREATE TABLE IF NOT EXISTS last_id (chat_id INTEGER PRIMARY KEY, msg_id INTEGER);
        CREATE TABLE IF NOT EXISTS channel_state (key TEXT PRIMARY KEY, chat_id INTEGER,
            title TEXT, status TEXT, error TEXT, retry_after REAL, updated REAL);
        """)
        self.db.commit()

    def msg_seen(self, chat_id: int, msg_id: int) -> bool:
        return self.db.execute("SELECT 1 FROM seen_msg WHERE chat_id=? AND msg_id=?",
                               (chat_id, msg_id)).fetchone() is not None

    def mark_msg(self, chat_id: int, msg_id: int) -> None:
        self.db.execute("INSERT OR IGNORE INTO seen_msg VALUES (?,?,?)", (chat_id, msg_id, time.time()))
        self.db.commit()

    def text_seen(self, h: str) -> bool:
        return self.db.execute("SELECT 1 FROM seen_text WHERE hash=?", (h,)).fetchone() is not None

    def mark_text(self, h: str, link: str) -> None:
        self.db.execute("INSERT OR IGNORE INTO seen_text VALUES (?,?,?)", (h, time.time(), link))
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


# ------------------------------------------------------------------ output
USERNAME_CACHE: dict[int, str] = {}   # bare chat id -> public username (filled from dialogs/refs)


def entity_username(chat) -> str | None:
    """Public username of a chat: .username, else an active entry of .usernames (multi-username /
    collectible channels have .username=None), else any entry, else the cache."""
    username = getattr(chat, "username", None)
    if not username:
        names = getattr(chat, "usernames", None) or []
        active = [u.username for u in names if getattr(u, "active", False)]
        username = (active or [u.username for u in names] or [None])[0]
    cid = getattr(chat, "id", None)
    if username and cid:
        USERNAME_CACHE[cid] = username
    elif cid:
        username = USERNAME_CACHE.get(cid)
    return username


def remember_username(chat_id: int, username: str | None) -> None:
    if chat_id and username:
        USERNAME_CACHE.setdefault(chat_id, username.lstrip("@"))


def message_link(chat, msg_id: int) -> str:
    """Public chats -> https://t.me/<username>/<id>; private chats -> https://t.me/c/<id>/<msg>."""
    username = entity_username(chat)
    if username:
        return f"https://t.me/{username}/{msg_id}"
    return f"https://t.me/c/{chat.id}/{msg_id}"


def build_record(chat, msg, keywords: list[str]) -> dict:
    username = entity_username(chat)
    return {
        "channel": f"@{username}" if username else str(getattr(chat, "id", "")),
        "title": getattr(chat, "title", None) or username or "",
        "link": message_link(chat, msg.id),
        "date": msg.date.isoformat() if msg.date else None,
        "text": msg.message or "",
        "keywords": keywords,
    }


def append_match(record: dict, path: Path = MATCHES_FILE) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def process_message(chat, msg, flt, state: State) -> dict | None:
    """Filter + dedupe one message. Returns a record if it is a new match.
    The record includes a 'profiles' list (e.g. ["evgeniy"], ["maksim"], or both).
    Older matches.jsonl lines without this field should be treated as evgeniy-only."""
    text = (msg.message or "").strip()
    chat_id = getattr(chat, "id", None) or 0
    if state.msg_seen(chat_id, msg.id):
        return None
    state.mark_msg(chat_id, msg.id)
    if hasattr(flt, "check_profiles"):
        ok, pos, _neg, profiles = flt.check_profiles(text)
    else:
        ok, pos, _neg = flt.check(text)
        profiles = [DEFAULT_PROFILE_ID] if ok else []
    if not ok:
        return None
    h = text_hash(text)
    link = message_link(chat, msg.id)
    if state.text_seen(h):
        log.info("duplicate text skipped: %s", link)
        return None
    state.mark_text(h, link)
    rec = build_record(chat, msg, pos)
    rec["profiles"] = profiles
    return rec


# ----------------------------------------------------------------- webhook
@dataclass
class Webhook:
    url: str | None = None
    headers: dict = field(default_factory=dict)
    retries: int = 6

    @classmethod
    def from_env(cls) -> "Webhook":
        env = load_env_file(WEBHOOK_ENV)
        url = env.get("WEBHOOK_URL") or None
        key = env.get("WEBHOOK_KEY", "")
        headers = {"Content-Type": "application/json", "User-Agent": "jobwatch/1.0"}
        if key:
            tmpl = env.get("WEBHOOK_AUTH_HEADER") or "Authorization: Bearer {key}"
            if "{key}" not in tmpl and "<key>" not in tmpl:
                tmpl = tmpl.rstrip() + " {key}"
            tmpl = tmpl.replace("<key>", "{key}")
            name, _, value = tmpl.partition(":")
            headers[name.strip()] = value.strip().replace("{key}", key)
        return cls(url=url, headers=headers, retries=int(env.get("WEBHOOK_RETRIES", "6")))

    def _post_once(self, payload: bytes) -> int:
        req = urllib.request.Request(self.url, data=payload, headers=self.headers, method="POST")
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status

    async def send(self, record: dict) -> bool:
        if not self.url:
            return False
        payload = json.dumps(record, ensure_ascii=False).encode("utf-8")
        delay = 5.0
        for attempt in range(1, self.retries + 1):
            try:
                status = await asyncio.to_thread(self._post_once, payload)
                if 200 <= status < 300:
                    log.info("webhook ok (%s) %s", status, record.get("link"))
                    return True
                log.warning("webhook status %s (attempt %d)", status, attempt)
            except urllib.error.HTTPError as e:
                log.warning("webhook HTTP %s (attempt %d)", e.code, attempt)
                if 400 <= e.code < 500 and e.code not in (408, 409, 425, 429):
                    break
            except Exception as e:  # never crash on webhook problems
                log.warning("webhook error %r (attempt %d)", e, attempt)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 300)
        log.error("webhook gave up for %s; saved to %s", record.get("link"), WEBHOOK_FAILED.name)
        try:
            with open(WEBHOOK_FAILED, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        except OSError:
            pass
        return False


# ------------------------------------------------------------------ folder
FOLDER_NAME = os.environ.get("JOBWATCH_FOLDER", "работа")


def folder_title(f) -> str:
    t = getattr(f, "title", "")
    return (getattr(t, "text", t) or "").strip()


async def get_folder(client, name: str = FOLDER_NAME):
    """Return the DialogFilter (or shared chatlist) titled `name` (case-insensitive), or None."""
    from telethon import functions
    res = await client(functions.messages.GetDialogFiltersRequest())
    filters = getattr(res, "filters", res)
    for f in filters:
        if hasattr(f, "include_peers") and folder_title(f).lower() == name.lower():
            return f
    return None


def folder_peers(f) -> list:
    """pinned_peers + include_peers of a folder (pinned chats are part of the folder too)."""
    out, seen = [], set()
    from telethon.utils import get_peer_id
    for p in list(getattr(f, "pinned_peers", []) or []) + list(getattr(f, "include_peers", []) or []):
        try:
            pid = get_peer_id(p)
        except Exception:
            continue
        if pid not in seen:
            seen.add(pid)
            out.append(p)
    return out


async def resolve_folder_entities(client, f, by_peer_id: dict | None = None) -> dict:
    """Map peer_id -> entity for every chat in the folder. `by_peer_id` (from iter_dialogs)
    avoids extra requests; missing ones are fetched with get_entity."""
    from telethon.utils import get_peer_id
    out = {}
    for p in folder_peers(f):
        pid = get_peer_id(p)
        ent = (by_peer_id or {}).get(pid)
        if ent is None:
            try:
                ent = await client.get_entity(p)
            except Exception as e:
                log.warning("folder peer %s unresolved: %r", pid, e)
                continue
        out[pid] = ent
    return out
