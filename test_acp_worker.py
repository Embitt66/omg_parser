import tempfile
import time
import unittest
from datetime import datetime, timedelta
from pathlib import Path

import jobwatch_db as jdb
from acp_client import AcpError
from acp_worker import MAX_ATTEMPTS, build_prompt, fail, quota_wait, recover_stuck


def quota_error(message):
    return AcpError("session/prompt", {"code": -32603, "message": message,
                                       "data": {"service": "session",
                                                "errorName": "provider.quota"}})


class ErrorClassificationTests(unittest.TestCase):
    def test_provider_quota_is_a_pause(self):
        # the exact error shape observed in the wild on the GLM coding plan
        e = quota_error("Internal error: Usage limit reached for 5 hour. "
                        "Your limit will reset at 2026-12-01 22:46:33")
        self.assertTrue(e.is_rate_limit)

    def test_http_429_is_a_pause(self):
        e = AcpError("session/prompt", {"code": -32000, "message": "rate limit exceeded",
                                        "data": {"errorName": "provider.rate-limit",
                                                 "status": 429}})
        self.assertTrue(e.is_rate_limit)

    def test_other_errors_are_not_pauses(self):
        e = AcpError("session/prompt", {"code": -32099, "message": "client timeout",
                                        "data": {"errorName": "client.timeout"}})
        self.assertFalse(e.is_rate_limit)
        e = AcpError("session/prompt", {"code": -32603, "message": "Internal error: boom",
                                        "data": {"errorName": "provider.error"}})
        self.assertFalse(e.is_rate_limit)


class QuotaWaitTests(unittest.TestCase):
    def test_parses_reset_time(self):
        reset = datetime.now() + timedelta(hours=2)
        e = quota_error("Usage limit reached. Your limit will reset at %s"
                        % reset.strftime("%Y-%m-%d %H:%M:%S"))
        wait = quota_wait(e)
        self.assertGreaterEqual(wait, 60)
        self.assertLessEqual(wait, 2.2 * 3600)

    def test_past_or_garbage_reset_falls_back(self):
        self.assertEqual(quota_wait(quota_error("reset at 2000-01-01 00:00:00")),
                         quota_wait(quota_error("no time here")))
        self.assertEqual(quota_wait(quota_error("no time here")), 900)


class WorkerHelperTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = jdb.connect(Path(self.tmp.name) / "jobwatch.db")
        now = time.time()
        self.db.execute(
            "INSERT INTO vacancies (link, title, company, text, origin, status, created_at,"
            " updated_at) VALUES ('https://x/1','T','C','t','live','matched',?,?)", (now, now))
        self.db.commit()
        self.vid = self.db.execute("SELECT id FROM vacancies").fetchone()["id"]

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_fail_backoff_then_cap(self):
        for i in range(MAX_ATTEMPTS - 1):
            out = fail(self.db, self.vid, "err%d" % i)
            self.assertIn("agent_failed", out)
            v = jdb.get_vacancy(self.db, self.vid)
            self.assertEqual(v["status"], jdb.V_AGENT_FAILED)
            self.assertGreater(v["agent_retry_at"], time.time())
        out = fail(self.db, self.vid, "err final")
        self.assertIn("rejected", out)
        v = jdb.get_vacancy(self.db, self.vid)
        self.assertEqual(v["status"], jdb.V_REJECTED)
        self.assertIn("agent failed %d times" % MAX_ATTEMPTS, v["verdict_reason"])

    def test_recover_stuck_releases_claims(self):
        jdb.set_vacancy_status(self.db, self.vid, jdb.V_AGENT_PENDING)
        self.assertEqual(recover_stuck(self.db), 1)
        self.assertEqual(jdb.get_vacancy(self.db, self.vid)["status"], jdb.V_MATCHED)

    def test_build_prompt_mentions_id_and_link(self):
        prompt = build_prompt({"id": 42, "title": "QML dev", "company": "X",
                               "link": "https://x/42"})
        self.assertIn("42", prompt)
        self.assertIn("https://x/42", prompt)
        self.assertIn("get_vacancy(42)", prompt)


if __name__ == "__main__":
    unittest.main()
