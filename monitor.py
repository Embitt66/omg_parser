#!/usr/bin/env python3
"""Long-running Telegram listener: watches the chats in the Telegram folder "работа"
(fallback: channels.txt if the folder does not exist), filters by keywords and stores
matches in state/jobwatch.db (origin 'live'), where acp_worker.py picks them up.

Reloads channels/keywords every --reload seconds and on SIGHUP.
Exit codes: 0 normal stop, 3 = session not logged in (supervisor will not restart).
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import random
import signal
import sys
import time
from logging.handlers import RotatingFileHandler

from telethon.utils import get_peer_id

import jobwatch_db as jdb
from jobwatch_common import (FOLDER_NAME, LOG_DIR, ChannelRef, MatchFilter,
                             entity_username, folder_peers, get_folder, load_channels,
                             make_client, process_message, remember_username,
                             resolve_folder_entities, secure_session_files)

log = logging.getLogger("jobwatch")
NOT_AUTHORIZED = 3


def setup_logging(log_file: str | None, verbose: bool) -> None:
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    root = logging.getLogger()
    root.setLevel(logging.DEBUG if verbose else logging.INFO)
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(fmt)
    root.addHandler(h)
    if log_file:
        LOG_DIR.mkdir(exist_ok=True)
        fh = RotatingFileHandler(log_file, maxBytes=5 * 1024 * 1024, backupCount=5, encoding="utf-8")
        fh.setFormatter(fmt)
        root.addHandler(fh)
    logging.getLogger("telethon").setLevel(logging.WARNING)


class Monitor:
    def __init__(self, args):
        self.args = args
        self.client = make_client()
        self.state = jdb.CollectorState(jdb.connect())
        self.filter = MatchFilter.from_files()
        self.watched: dict[int, object] = {}       # chat_id -> entity
        self.refs: list[ChannelRef] = []
        self.reload_event = asyncio.Event()
        self.joins_this_cycle = 0
        self.by_peer: dict = {}
        self.source = "?"

    # ------------------------------------------------------------ channels
    async def _dialog_index(self):
        by_user, by_id = {}, {}
        self.by_peer = {}
        async for d in self.client.iter_dialogs():
            ent = d.entity
            by_id[ent.id] = ent
            self.by_peer[get_peer_id(ent)] = ent
            entity_username(ent)   # warm the username cache for links
            names = []
            if getattr(ent, "username", None):
                names.append(ent.username)
            for u in getattr(ent, "usernames", None) or []:
                names.append(u.username)
            for n in names:
                by_user[n.lower()] = ent
        return by_user, by_id

    async def _join(self, ref: ChannelRef):
        from telethon import errors, functions
        if self.joins_this_cycle >= self.args.max_joins:
            return None
        row = self.state.channel(ref.key)
        if row and row[4] and row[4] > time.time():
            return None  # retry later
        self.joins_this_cycle += 1
        try:
            if ref.kind == "invite":
                res = await self.client(functions.messages.ImportChatInviteRequest(ref.value))
                ent = res.chats[0]
            else:
                from telethon.tl.types import Channel
                ent = await self.client.get_entity(ref.value)
                if not isinstance(ent, Channel):
                    raise ValueError(f"{ref.raw} is not a channel/supergroup")
                if ent.left:
                    await self.client(functions.channels.JoinChannelRequest(ent))
                    ent = await self.client.get_entity(ent)
            log.info("joined %s (%s)", ref.raw, getattr(ent, "title", ""))
            self.state.set_channel(ref.key, ent.id, getattr(ent, "title", None), "joined", None, None)
            return ent
        except errors.FloodWaitError as e:
            log.warning("FloodWait %ss while joining %s; postponing joins", e.seconds, ref.raw)
            self.state.set_channel(ref.key, status="flood", error=f"FloodWait {e.seconds}",
                                   retry_after=time.time() + e.seconds + 30)
            self.joins_this_cycle = self.args.max_joins  # stop joining this cycle
        except errors.UserAlreadyParticipantError:
            log.info("already a member of %s; will be picked up from dialogs next cycle", ref.raw)
            self.state.set_channel(ref.key, status="joined", error=None, retry_after=None)
        except errors.ChannelsTooMuchError:
            log.error("account is in too many channels; cannot join %s", ref.raw)
            self.state.set_channel(ref.key, status="error", error="ChannelsTooMuch",
                                   retry_after=time.time() + 86400)
        except (ValueError, errors.UsernameInvalidError, errors.UsernameNotOccupiedError,
                errors.InviteHashExpiredError, errors.InviteHashInvalidError,
                errors.ChannelPrivateError) as e:
            log.error("cannot use %s: %r", ref.raw, e)
            self.state.set_channel(ref.key, status="error", error=repr(e)[:200],
                                   retry_after=time.time() + 6 * 3600)
        except errors.RPCError as e:
            log.error("join %s failed: %r", ref.raw, e)
            self.state.set_channel(ref.key, status="error", error=repr(e)[:200],
                                   retry_after=time.time() + 3600)
        return None

    async def refresh_channels(self):
        self.filter.reload()
        jdb.sync_config(self.state.db, self.filter)    # profiles/keywords/blacklist for the agent
        self.refs = load_channels()
        for cid, uname in self.state.username_ids().items():
            remember_username(cid, uname)
        by_user, by_id = await self._dialog_index()
        folder = None
        try:
            folder = await get_folder(self.client, FOLDER_NAME)
        except Exception as e:
            log.warning("cannot read folders (%r); falling back to channels.txt", e)
        if folder is not None:
            watched = await resolve_folder_entities(self.client, folder, self.by_peer)
            if any(getattr(folder, k, False) for k in ("contacts", "non_contacts", "groups", "broadcasts", "bots")):
                log.info("folder %r has category flags (all groups/channels/...); only explicitly "
                         "included chats are watched", FOLDER_NAME)
            self.source = "folder"
            self._apply_watched(watched)
            await self._init_last_ids()
            log.info("watching %d chats from folder %r (%d listed in folder; auto-join off, "
                     "channels.txt ignored)", len(self.watched), FOLDER_NAME, len(folder_peers(folder)))
            return
        self.source = "channels.txt"
        log.warning("folder %r not found; using channels.txt (%d entries)", FOLDER_NAME, len(self.refs))
        watched = {}
        pending = []
        for ref in self.refs:
            ent = None
            if ref.kind == "username":
                ent = by_user.get(ref.value)
            else:
                row = self.state.channel(ref.key)
                if row and row[0]:
                    ent = by_id.get(row[0])
            if ent is not None:
                watched[get_peer_id(ent)] = ent
            else:
                pending.append(ref)
        self.joins_this_cycle = 0
        for i, ref in enumerate(pending):
            if self.args.no_join:
                log.info("not joined (auto-join disabled): %s", ref.raw)
                continue
            if self.joins_this_cycle >= self.args.max_joins:
                log.info("%d channel(s) left to join next cycle", len(pending) - i)
                break
            ent = await self._join(ref)
            if ent is not None:
                watched[get_peer_id(ent)] = ent
            await asyncio.sleep(random.uniform(self.args.join_delay, self.args.join_delay * 2))
        self._apply_watched(watched)
        await self._init_last_ids()
        log.info("watching %d chats from channels.txt (%d listed)", len(self.watched), len(self.refs))

    def _apply_watched(self, watched: dict):
        added = set(watched) - set(self.watched)
        removed = set(self.watched) - set(watched)
        for pid in added:
            log.info("+ watch %s (%s)", getattr(watched[pid], "title", pid),
                     "@" + (entity_username(watched[pid]) or "private"))
        for pid in removed:
            log.info("- unwatch %s", getattr(self.watched[pid], "title", pid))
        self._added = added
        self.watched = watched

    async def _init_last_ids(self):
        for pid in getattr(self, "_added", ()):
            ent = self.watched.get(pid)
            if ent is None or self.state.get_last_id(ent.id) is not None:
                continue
            try:
                msgs = await self.client.get_messages(ent, limit=1)
                if msgs:
                    self.state.set_last_id(ent.id, msgs[0].id)
            except Exception as e:
                log.debug("last id for %s: %r", pid, e)

    # ------------------------------------------------------------ messages
    def _store(self, rec: dict) -> None:
        """Persist a new match for the agent. process_message calls it before the
        message is marked seen, so a failure here only makes the poll loop retry."""
        vid, _ = jdb.insert_vacancy(self.state.db, rec, origin="live")
        jdb.mark_vacancy_profiles(self.state.db, vid, rec.get("profiles") or [],
                                  rec.get("keywords") or [])

    async def handle(self, chat, msg, source: str):
        rec = process_message(chat, msg, self.filter, self.state, store=self._store)
        self.state.set_last_id(chat.id, msg.id)
        if not rec:
            return
        log.info("MATCH [%s] %s %s", source, rec["link"], rec["keywords"])

    async def on_new_message(self, event):
        try:
            if event.chat_id is None:
                return
            ent = self.watched.get(event.chat_id)
            if ent is None:
                return
            await self.handle(ent, event.message, "live")
        except Exception:
            log.exception("handler error")

    async def poll_loop(self):
        """Safety net: periodically fetch messages newer than the last seen id,
        in case live updates were missed (reconnects, large channels)."""
        while True:
            await asyncio.sleep(self.args.poll)
            for pid, ent in list(self.watched.items()):
                last = self.state.get_last_id(ent.id)
                if last is None:
                    continue
                try:
                    msgs = await self.client.get_messages(ent, limit=50, min_id=last)
                    for m in reversed(msgs):
                        await self.handle(ent, m, "poll")
                except Exception as e:
                    log.warning("poll %s: %r", getattr(ent, "title", pid), e)
                await asyncio.sleep(2)

    async def reload_loop(self):
        while True:
            try:
                await asyncio.wait_for(self.reload_event.wait(), timeout=self.args.reload)
                log.info("SIGHUP: reloading")
            except asyncio.TimeoutError:
                pass
            self.reload_event.clear()
            try:
                await self.refresh_channels()
            except Exception:
                log.exception("refresh failed")

    async def run(self) -> int:
        from telethon import events
        await self.client.connect()
        if not await self.client.is_user_authorized():
            log.error("NOT_LOGGED_IN: an authorized Telethon session is required in session/jobwatch.session")
            await self.client.disconnect()
            return NOT_AUTHORIZED
        secure_session_files()
        me = await self.client.get_me()
        log.info("logged in as @%s", me.username or me.id)
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGHUP, self.reload_event.set)
        stop = asyncio.Event()
        for s in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(s, stop.set)
        await self.refresh_channels()
        self.client.add_event_handler(self.on_new_message, events.NewMessage(incoming=True))
        tasks = [asyncio.create_task(self.reload_loop()), asyncio.create_task(self.poll_loop()),
                 asyncio.create_task(self.client.run_until_disconnected())]
        stopper = asyncio.create_task(stop.wait())
        done, _ = await asyncio.wait(tasks + [stopper], return_when=asyncio.FIRST_COMPLETED)
        for t in tasks + [stopper]:
            t.cancel()
        await self.client.disconnect()
        self.state.db.close()
        if stopper in done:
            log.info("stopped by signal")
            return 0
        for t in done:
            if t.exception():
                raise t.exception()
        log.warning("disconnected")
        return 1


def test_filter(texts):
    flt = MatchFilter.from_files()
    for t in texts:
        ok, pos, neg, profiles = flt.check_profiles(t)
        print(f"{'MATCH' if ok else 'skip '} profiles={profiles} pos={pos} neg={neg} :: {t[:80]!r}")


def main() -> int:
    ap = argparse.ArgumentParser(description="jobwatch Telegram channel monitor")
    ap.add_argument("--log-file", default=None, help="also log to this file (rotated 5MB x5)")
    ap.add_argument("--reload", type=int, default=300, help="seconds between folder/keyword reloads (<=600)")
    ap.add_argument("--poll", type=int, default=900, help="seconds between catch-up polls")
    ap.add_argument("--max-joins", type=int, default=5, help="max channel joins per reload cycle")
    ap.add_argument("--join-delay", type=float, default=30, help="min seconds between joins")
    ap.add_argument("--no-join", action="store_true", help="never join channels automatically")
    ap.add_argument("--test-filter", nargs="+", metavar="TEXT", help="test keyword filter and exit")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    if a.test_filter:
        test_filter(a.test_filter)
        return 0
    setup_logging(a.log_file, a.verbose)
    return asyncio.run(Monitor(a).run())


if __name__ == "__main__":
    sys.exit(main())
