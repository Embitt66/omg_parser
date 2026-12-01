#!/usr/bin/env python3
"""jobwatch_cli.py: operator commands on top of state/jobwatch.db (stdlib only).

  status                        vacancies / deliveries / sources / profiles at a glance
  sync                          mirror profiles.json + keywords_*.txt + employer_blacklist.txt
                                into the DB now (the collectors do this every cycle too)
  telegram-chats                chats the bot has seen (getUpdates) -> chat ids
  set-chat PROFILE_ID CHAT_ID   where the agent's messages for a profile go
  drain                         run the due deliveries now; really sends unless JOBWATCH_DRY_RUN=1

Tokens come from .env (or the environment) and are never printed.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import jobwatch_db as jdb
from jobwatch_common import MatchFilter
from jobwatch_mcp import drain_deliveries, load_config, telegram_call


def cmd_status(db, cfg, args) -> int:
    print("vacancies:")
    for status, origin, n in db.execute(
            "SELECT status, origin, COUNT(*) FROM vacancies GROUP BY status, origin ORDER BY 1, 2"):
        print("  %-16s %-10s %d" % (status, origin, n))
    print("deliveries:")
    for dest, status, n in db.execute(
            "SELECT destination, status, COUNT(*) FROM deliveries GROUP BY destination, status ORDER BY 1, 2"):
        print("  %-28s %-8s %d" % (dest, status, n))
    print("sources:")
    for source, seeded, last_ok, last_err, last_count in db.execute(
            "SELECT source, seeded, last_ok, last_err, last_count FROM board_meta ORDER BY source"):
        ok = time.strftime("%Y-%m-%d %H:%M", time.localtime(last_ok)) if last_ok else "-"
        print("  %-14s seeded=%-3s last_ok=%s items=%s%s" % (
            source, "yes" if seeded else "no", ok, last_count, "  ERR " + last_err if last_err else ""))
    print("profiles:")
    for pid, name, tg, chat_id, active in db.execute(
            "SELECT id, name, tg_username, chat_id, active FROM profiles ORDER BY id"):
        print("  %-10s %-20s tg=%-12s chat_id=%-14s active=%s" % (
            pid, name, tg or "-", chat_id if chat_id is not None else "-", active))
    return 0


def cmd_sync(db, cfg, args) -> int:
    out = jdb.sync_config(db, MatchFilter.from_files())
    print(json.dumps(out, ensure_ascii=False))
    return 0


def cmd_telegram_chats(db, cfg, args) -> int:
    """Chats seen by the bot: ask the person to /start the bot in private (or post in
    the group), then run this and copy the id into `set-chat`."""
    chats = {}
    for update in telegram_call(cfg, "getUpdates", {"timeout": 0}):
        msg = update.get("message") or update.get("channel_post") or {}
        chat = msg.get("chat") or {}
        if chat:
            chats[chat["id"]] = chat.get("title") or chat.get("username") or chat.get("first_name")
    print(json.dumps(chats, ensure_ascii=False, indent=2))
    return 0


def cmd_set_chat(db, cfg, args) -> int:
    cur = db.execute("UPDATE profiles SET chat_id=?, updated_at=? WHERE id=?",
                     (int(args.chat_id), time.time(), args.profile_id))
    db.commit()
    if not cur.rowcount:
        print("unknown profile %r (see: status)" % args.profile_id)
        return 1
    print("ok: messages for %r go to chat %s" % (args.profile_id, args.chat_id))
    return 0


def cmd_drain(db, cfg, args) -> int:
    outcomes = drain_deliveries(db, cfg)
    if not outcomes:
        print("nothing due")
    for out in outcomes:
        print("%s: %s%s" % (out["destination"], out["status"],
                            "  " + out["error"] if out.get("error") else ""))
    return 0


COMMANDS = {"status": cmd_status, "sync": cmd_sync, "telegram-chats": cmd_telegram_chats,
            "set-chat": cmd_set_chat, "drain": cmd_drain}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=str(jdb.DB_PATH), help="jobwatch.db location")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name, help_text in (("status", "vacancies / deliveries / sources / profiles"),
                            ("sync", "mirror profiles.json + keywords + blacklist into the DB"),
                            ("telegram-chats", "chats the bot has seen -> chat ids"),
                            ("drain", "run due deliveries now (really sends unless JOBWATCH_DRY_RUN=1)")):
        sub.add_parser(name, help=help_text)
    sc = sub.add_parser("set-chat", help="set the Telegram chat id of a profile")
    sc.add_argument("profile_id")
    sc.add_argument("chat_id")
    args = ap.parse_args()

    db = jdb.connect(Path(args.db))
    cfg = load_config()
    try:
        return COMMANDS[args.cmd](db, cfg, args)
    finally:
        db.close()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as error:     # config/token problems; the message never carries the token
        raise SystemExit(str(error))
