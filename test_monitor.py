import asyncio
import json
import sqlite3
import sys
import tempfile
import time
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path

# monitor.py imports telethon at module level; where the package is not installed a stub
# is enough, because these tests never build a client.
if "telethon" not in sys.modules:
    _tg = types.ModuleType("telethon")
    _utils = types.ModuleType("telethon.utils")
    _utils.get_peer_id = lambda entity: entity.id
    _tg.utils = _utils
    sys.modules["telethon"] = _tg
    sys.modules["telethon.utils"] = _utils

import jobwatch_db as jdb
import monitor
from jobwatch_common import KeywordFilter, MatchFilter, Profile, _compile, process_message


def chat(cid=-100123, username="qtjobs"):
    return types.SimpleNamespace(id=cid, username=username, usernames=[], title="Qt Jobs")


def message(mid, text):
    return types.SimpleNamespace(id=mid, date=datetime(2026, 12, 1, tzinfo=timezone.utc), message=text)


class MonitorStoreTests(unittest.TestCase):
    """monitor.py -> process_message(store=...) -> state/jobwatch.db"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = jdb.connect(Path(self.tmp.name) / "jobwatch.db")
        now = time.time()
        for pid in ("evgeniy", "maksim"):
            self.db.execute("INSERT INTO profiles (id, name, created_at, updated_at) VALUES (?,?,?,?)",
                            (pid, pid, now, now))
        self.db.commit()
        self.st = jdb.CollectorState(self.db)
        self.flt = MatchFilter()
        self.flt.profiles = [
            Profile(id="evgeniy", name="evgeniy", telegram=None,
                    filter=KeywordFilter(profile_id="evgeniy", strong=[("qml", _compile("qml"))])),
            Profile(id="maksim", name="maksim", telegram=None,
                    filter=KeywordFilter(profile_id="maksim", strong=[("1[cс]", _compile("1[cс]"))])),
        ]
        self.m = monitor.Monitor.__new__(monitor.Monitor)
        self.m.state, self.m.filter = self.st, self.flt

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def vacancies(self):
        return [dict(r) for r in self.db.execute("SELECT * FROM vacancies")]

    def test_match_is_stored_once_with_the_matching_profiles(self):
        msg = message(5, "QML developer wanted\nremote, $5k")
        asyncio.run(self.m.handle(chat(), msg, "live"))
        v = self.vacancies()
        self.assertEqual(len(v), 1)
        self.assertEqual((v[0]["source"], v[0]["origin"], v[0]["status"]),
                         ("telegram", "live", jdb.V_MATCHED))
        self.assertEqual((v[0]["title"], v[0]["board"], v[0]["company"]),
                         ("QML developer wanted", "@qtjobs", ""))
        self.assertEqual(v[0]["link"], "https://t.me/qtjobs/5")
        self.assertEqual(v[0]["text"], "QML developer wanted\nremote, $5k")
        self.assertEqual([(r[0], r[1]) for r in self.db.execute(
            "SELECT profile_id, keywords FROM vacancy_profiles")], [("evgeniy", '["qml"]')])
        self.assertEqual(jdb.pending_agent_vacancies(self.db)[0]["id"], v[0]["id"])
        # the poll safety net re-fetches the same message: handled again, stored once
        asyncio.run(self.m.handle(chat(), msg, "poll"))
        self.assertEqual(len(self.vacancies()), 1)
        self.assertTrue(self.st.msg_seen(-100123, 5))
        self.assertEqual(self.st.get_last_id(-100123), 5)

    def test_same_text_in_another_chat_is_stored_once(self):
        asyncio.run(self.m.handle(chat(), message(5, "QML developer wanted"), "live"))
        asyncio.run(self.m.handle(chat(-100999, "other"), message(7, "QML developer wanted"), "live"))
        self.assertEqual([v["link"] for v in self.vacancies()], ["https://t.me/qtjobs/5"])
        self.assertTrue(self.st.msg_seen(-100999, 7))      # handled there too, just not a new match
        self.assertEqual(self.st.get_last_id(-100999), 7)

    def test_non_match_is_marked_and_not_stored(self):
        asyncio.run(self.m.handle(chat(), message(5, "casino party tonight"), "live"))
        self.assertEqual(self.vacancies(), [])
        self.assertTrue(self.st.msg_seen(-100123, 5))
        self.assertEqual(self.st.get_last_id(-100123), 5)

    def test_store_failure_leaves_the_message_retryable(self):
        def locked(rec):
            raise sqlite3.OperationalError("database is locked")

        with self.assertRaises(sqlite3.OperationalError):
            process_message(chat(), message(5, "QML developer wanted"), self.flt, self.st, store=locked)
        self.assertEqual(self.vacancies(), [])
        self.assertFalse(self.st.msg_seen(-100123, 5))     # nothing marked: the poll loop fetches it again
        asyncio.run(self.m.handle(chat(), message(5, "QML developer wanted"), "poll"))
        self.assertEqual(len(self.vacancies()), 1)

    def test_without_a_store_the_filter_alone_still_dedupes(self):
        rec = process_message(chat(), message(5, "1С стажёр"), self.flt, self.st)
        self.assertEqual(rec["profiles"], ["maksim"])
        self.assertEqual(rec["source"], "telegram")
        self.assertEqual(json.loads(json.dumps(rec, ensure_ascii=False))["title"], "1С стажёр")
        self.assertIsNone(process_message(chat(), message(5, "1С стажёр"), self.flt, self.st))
        self.assertEqual(self.vacancies(), [])


if __name__ == "__main__":
    unittest.main()
