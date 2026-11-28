"""Deliver matches.jsonl independently to Anytype v2 and Telegram Bot API.

No third-party packages. Run --check, --telegram-chats, --once or --follow.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import sqlite3
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = Path(__file__).resolve().parent


def read_config(path):
    config = {}
    if path.exists():
        for raw in path.read_text(encoding="utf-8-sig").splitlines():
            line = raw.strip()
            if not line or line.startswith('#'):
                continue
            if line.startswith('export '):
                line = line[7:].strip()
            name, separator, value = line.partition('=')
            if not separator:
                continue
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            config[name.strip()] = value
    for name, value in os.environ.items():
        if name.startswith(('ANYTYPE_', 'TELEGRAM_')):
            config[name] = value
    return config


def secret(config, name):
    value = os.environ.get(name) or config.get(name, "")
    if value:
        return value
    path = config.get(name + "_FILE")
    if not path:
        return ""
    if not Path(path).exists():
        return ""
    if os.name != "nt":
        raise ValueError("Encrypted key files require Windows; use environment variables")
    env = dict(os.environ, JOBWATCH_SECRET_FILE=str(Path(path).resolve()))
    result = subprocess.run([
        "powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
        "$s=Import-Clixml -LiteralPath $env:JOBWATCH_SECRET_FILE; "
        "$c=New-Object System.Net.NetworkCredential('', $s); [Console]::Write($c.Password)",
    ], env=env, capture_output=True, text=True, creationflags=0x08000000)
    if result.returncode:
        raise ValueError("Cannot read encrypted key file")
    return result.stdout.strip()


class ApiError(Exception):
    pass


def request(url, body=None, headers=None):
    data = None if body is None else json.dumps(body, ensure_ascii=False).encode()
    req = urllib.request.Request(url, data=data, headers={
        "Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        # Never log a Telegram request URL: it contains the bot token.
        raise ApiError(f"HTTP {error.code}") from None
    except (OSError, ValueError):
        raise ApiError("Network error or invalid JSON response") from None


def format_body(record):
    fields = [("Компания", "company"), ("Зарплата", "salary"),
              ("Локация", "location"), ("Дата", "date"), ("Источник", "channel")]
    lines = [f"{label}: {record[key]}" for label, key in fields if record.get(key)]
    lines += [f"Профили: {', '.join(record.get('profiles') or ['evgeniy'])}",
              f"Ссылка: {record['link']}", "", record.get("text", "")]
    return "\n".join(lines)


def telegram_text(record):
    # UTF-16 units account for Telegram's message limit even with emoji.
    text = f"{record.get('title') or 'Вакансия'}\n\n{format_body(record)}"
    encoded = text.encode("utf-16-le")
    if len(encoded) > 8000:
        text = encoded[:7800].decode("utf-16-le", errors="ignore") + "\n…\n" + record['link']
    if len(text.encode("utf-16-le")) > 8192:
        raise ValueError("Vacancy URL is too long for Telegram")
    return text


class Delivery:
    def __init__(self, config, db_path):
        self.config = config
        self.anykey = secret(config, "ANYTYPE_API_KEY")
        self.token = secret(config, "TELEGRAM_BOT_TOKEN")
        if self.token and not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]{20,}", self.token):
            raise ValueError("Invalid Telegram token; set TELEGRAM_BOT_TOKEN in .env")
        self.anybase = config.get("ANYTYPE_URL", "http://127.0.0.1:31009").rstrip('/')
        self.space = config.get("ANYTYPE_SPACE_ID", "")
        self.chat = str(config.get("TELEGRAM_CHAT_ID") or "")
        self.type = config.get("ANYTYPE_TYPE", "")
        self.db = sqlite3.connect(db_path, timeout=30)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS jobs(link TEXT PRIMARY KEY, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS deliveries(
                link TEXT, destination TEXT, status TEXT, attempts INTEGER DEFAULT 0,
                retry_at REAL DEFAULT 0, remote_id TEXT, error TEXT,
                PRIMARY KEY(link, destination));
        """)

    def any(self, path, body=None, extra=None):
        return request(self.anybase + path, body, {
            "Authorization": "Bearer " + self.anykey, **(extra or {})})

    def tg(self, method, body=None):
        data = request(f"https://api.telegram.org/bot{self.token}/{method}", body)
        if not data.get("ok"):
            raise ApiError("Telegram API rejected the request")
        return data["result"]

    def destinations(self):
        out = {}
        if self.anykey and self.space and self.type:
            out["anytype:" + self.space] = self.send_anytype
        if self.token and self.chat:
            out["telegram:" + self.chat] = self.send_telegram
        return out

    def send_anytype(self, record):
        space = urllib.parse.quote(self.space, safe="")
        key = hashlib.sha256((self.space + record["link"]).encode()).hexdigest()
        result = self.any(f"/v2/spaces/{space}/objects", {
            "type": self.type, "name": record.get("title") or "Вакансия",
            "markdown": format_body(record),
        }, {"Idempotency-Key": "jobwatch-" + key})
        obj = result.get("object") or result.get("data") or result
        oid = obj.get("id")
        if not oid:
            raise ApiError("Anytype response has no object ID")
        self.any(f"/v2/spaces/{space}/objects/{urllib.parse.quote(oid, safe='')}")
        return oid

    def send_telegram(self, record):
        result = self.tg("sendMessage", {"chat_id": self.chat,
            "text": telegram_text(record), "link_preview_options": {"is_disabled": True}})
        return str(result["message_id"])

    def ingest(self, path):
        if not path.exists():
            return 0
        count = 0
        with path.open(encoding="utf-8-sig") as stream:
            for line_number, line in enumerate(stream, 1):
                if not line.endswith('\n'):
                    break  # The producer may still be appending this record.
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                    if not isinstance(record, dict) or not isinstance(record.get("link"), str) or not record["link"]:
                        raise ValueError()
                except (ValueError, TypeError):
                    print(f"Skipped invalid record at line {line_number}")
                    continue
                cur = self.db.execute("INSERT OR IGNORE INTO jobs VALUES (?,?)",
                    (record["link"], json.dumps(record, ensure_ascii=False)))
                count += cur.rowcount
        self.db.commit()
        return count

    def run_once(self, path):
        self.ingest(path)
        destinations = self.destinations()
        if not destinations:
            print("No complete destination configuration; jobs retained locally")
            return
        for destination, send in destinations.items():
            self.db.execute("INSERT OR IGNORE INTO deliveries(link,destination,status) "
                "SELECT link,?,'pending' FROM jobs", (destination,))
            self.db.commit()
            rows = self.db.execute("SELECT d.link,j.payload,d.attempts FROM deliveries d "
                "JOIN jobs j ON d.link=j.link WHERE d.destination=? AND d.status='pending' "
                "AND d.retry_at<=?", (destination, time.time())).fetchall()
            for link, payload, attempts in rows:
                try:
                    remote_id = send(json.loads(payload))
                except Exception as error:
                    # Store only safe diagnostic categories, never exception URLs or credentials.
                    message = str(error) if isinstance(error, ApiError) else type(error).__name__
                    delay = min(30 * 2 ** min(attempts, 10), 3600)
                    self.db.execute("UPDATE deliveries SET attempts=attempts+1,retry_at=?,error=? "
                        "WHERE link=? AND destination=?", (time.time()+delay, message, link, destination))
                    print(f"{destination.split(':')[0]} pending: {message}")
                else:
                    self.db.execute("UPDATE deliveries SET status='sent',remote_id=?,error=NULL "
                        "WHERE link=? AND destination=?", (remote_id, link, destination))
                    print(f"{destination.split(':')[0]} sent")
                self.db.commit()
                if destination.startswith("telegram:"):
                    time.sleep(1.1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group(required=True)
    for mode in ("check", "once", "follow", "telegram-chats"):
        modes.add_argument("--" + mode, action="store_true")
    parser.add_argument("--env-file", type=Path, default=BASE / ".env")
    parser.add_argument("--input", type=Path, default=BASE / "matches.jsonl")
    parser.add_argument("--state", type=Path, default=BASE / "state" / "delivery.sqlite")
    args = parser.parse_args()
    config = read_config(args.env_file)
    args.state.parent.mkdir(parents=True, exist_ok=True)
    # SQLite's exclusive transaction is a process lock, released automatically on exit.
    lock = sqlite3.connect(str(args.state) + ".lock", timeout=0)
    try:
        lock.execute("CREATE TABLE IF NOT EXISTS worker(id INTEGER)")
        lock.execute("BEGIN EXCLUSIVE")
    except sqlite3.OperationalError:
        raise SystemExit("Another delivery worker is already running") from None
    worker = Delivery(config, args.state)
    try:
        if args.check:
            if worker.anykey:
                spaces = worker.any('/v2/spaces?ids=full')
                print("Anytype accessible spaces:", json.dumps(spaces, ensure_ascii=False))
                if worker.space:
                    path = '/v2/spaces/' + urllib.parse.quote(worker.space, safe='')
                    print("Anytype types:", json.dumps(worker.any(path + '/types'), ensure_ascii=False))
            else:
                print("Anytype key missing")
            print("Telegram bot:", worker.tg('getMe').get('username') if worker.token else "token missing")
        elif args.telegram_chats:
            if not worker.token:
                raise ValueError("Telegram token missing")
            chats = {}
            for update in worker.tg('getUpdates', {"timeout": 0}):
                msg = update.get('message') or update.get('channel_post') or {}
                chat = msg.get('chat') or {}
                if chat:
                    chats[chat['id']] = chat.get('title') or chat.get('username') or chat.get('first_name')
            print(json.dumps(chats, ensure_ascii=False))
        else:
            while True:
                worker.run_once(args.input)
                if not args.follow:
                    break
                time.sleep(15)
    finally:
        worker.db.close()
        lock.close()


if __name__ == '__main__':
    try:
        main()
    except (ApiError, ValueError, OSError) as error:
        # Tracebacks from network calls could expose token-bearing URLs.
        raise SystemExit(str(error) if isinstance(error, ApiError) else type(error).__name__ + ': check local settings') from None
