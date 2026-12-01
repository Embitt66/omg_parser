import tempfile
import time
import unittest
from pathlib import Path

import jobwatch_db as jdb
import jobwatch_mcp as mcp
from jobwatch_db import (C_BLACKLISTED, C_OK, C_PROBLEMATIC, V_DELIVERABLE, V_DELIVERED,
                         V_REJECTED)


def make_db():
    tmp = tempfile.TemporaryDirectory()
    db = jdb.connect(Path(tmp.name) / "jobwatch.db")
    return tmp, db


def seed(db):
    now = time.time()
    db.execute("INSERT INTO profiles (id, name, chat_id, preferences, created_at, updated_at)"
               " VALUES ('evgeniy','Евгений',-100,'любит remote',?,?)", (now, now))
    db.execute("INSERT INTO profiles (id, name, chat_id, preferences, created_at, updated_at)"
               " VALUES ('maksim','Максим',NULL,'1С-трек',?,?)", (now, now))
    db.commit()
    vid, _ = jdb.insert_vacancy(db, {
        "source": "s", "channel": "c", "title": "QML dev", "company": "GoodCorp",
        "link": "https://good.example/1", "date": "2026-11-28T00:00:00+00:00",
        "text": "QML dev\n\nqt qml", "profiles": None})
    jdb.mark_vacancy_profiles(db, vid, ["evgeniy", "maksim"], ["qml"])
    return vid


DRY = {"dry_run": True}


class ToolTests(unittest.TestCase):
    def setUp(self):
        self.tmp, self.db = make_db()
        self.vid = seed(self.db)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_get_vacancy_includes_profiles_and_registry(self):
        payload = mcp.t_get_vacancy(self.db, DRY, {"vacancy_id": self.vid})
        self.assertEqual(payload["title"], "QML dev")
        self.assertEqual(payload["company_registry"]["known"], False)
        self.assertEqual({p["profile_id"] for p in payload["profiles"]},
                         {"evgeniy", "maksim"})
        self.assertEqual(payload["profiles"][0]["matched_keywords"], ["qml"])

    def test_get_profile_reads_preferences(self):
        payload = mcp.t_get_profile(self.db, DRY, {"profile_id": "maksim"})
        self.assertEqual(payload["preferences"], "1С-трек")
        self.assertEqual(payload["resume"], "")

    def test_reject_verdict(self):
        out = mcp.t_set_verdict(self.db, DRY, {
            "vacancy_id": self.vid, "verdict": "reject", "reason": "не вакансия"})
        self.assertEqual(out["status"], V_REJECTED)
        v = jdb.get_vacancy(self.db, self.vid)
        self.assertEqual(v["status"], V_REJECTED)
        self.assertEqual(v["verdict_reason"], "не вакансия")

    def test_deliver_verdict_enqueues_per_profile_and_anytype(self):
        out = mcp.t_set_verdict(self.db, DRY, {
            "vacancy_id": self.vid, "verdict": "deliver", "reason": "подходит"})
        self.assertEqual(out["status"], V_DELIVERABLE)
        dests = set(out["deliveries_enqueued"])
        # evgeniy has chat_id; maksim gets a dryrun destination; anytype simulated
        self.assertIn("telegram:-100", dests)
        self.assertIn("dryrun:maksim", dests)
        self.assertIn("anytype:dryrun", dests)
        # message texts are stored per delivery, not on the vacancy
        mcp.t_deliver(self.db, DRY, {"vacancy_id": self.vid, "profile_id": "evgeniy",
                                     "message_text": "Вакансия для Евгения"})
        mcp.t_deliver(self.db, DRY, {"vacancy_id": self.vid, "profile_id": "maksim",
                                     "message_text": "Вакансия для Максима"})
        texts = dict(self.db.execute(
            "SELECT profile_id, message_text FROM deliveries "
            "WHERE destination LIKE 'telegram:%' OR destination LIKE 'dryrun:%'").fetchall())
        self.assertEqual(texts["evgeniy"], "Вакансия для Евгения")
        self.assertEqual(texts["maksim"], "Вакансия для Максима")

    def test_deliver_is_idempotent_and_finalizes_vacancy(self):
        mcp.t_set_verdict(self.db, DRY, {"vacancy_id": self.vid, "verdict": "deliver",
                                         "reason": "подходит"})
        first = mcp.t_deliver(self.db, DRY, {
            "vacancy_id": self.vid, "profile_id": "evgeniy", "message_text": "текст"})
        second = mcp.t_deliver(self.db, DRY, {
            "vacancy_id": self.vid, "profile_id": "evgeniy", "message_text": "текст"})
        mcp.t_deliver(self.db, DRY, {
            "vacancy_id": self.vid, "profile_id": "maksim", "message_text": "текст для М"})
        self.assertEqual(first["status"], "sent")
        self.assertEqual(second["status"], "already_sent")
        # one telegram row only
        count = self.db.execute(
            "SELECT COUNT(*) FROM deliveries WHERE destination LIKE 'telegram:%'").fetchone()[0]
        self.assertEqual(count, 1)
        # anytype archives the raw vacancy even though no message was composed for it
        mcp.drain_deliveries(self.db, DRY)
        any_row = self.db.execute(
            "SELECT status, message_text FROM deliveries WHERE destination LIKE 'anytype:%'"
        ).fetchone()
        self.assertEqual(any_row["status"], "sent")
        self.assertIn("Компания: GoodCorp", any_row["message_text"])
        self.assertEqual(jdb.get_vacancy(self.db, self.vid)["status"], V_DELIVERED)

    def test_forgotten_profile_fails_visibly(self):
        mcp.t_set_verdict(self.db, DRY, {"vacancy_id": self.vid, "verdict": "deliver",
                                         "reason": "подходит"})
        mcp.t_deliver(self.db, DRY, {
            "vacancy_id": self.vid, "profile_id": "evgeniy", "message_text": "текст"})
        mcp.drain_deliveries(self.db, DRY)
        row = self.db.execute(
            "SELECT status, error FROM deliveries WHERE destination='dryrun:maksim'").fetchone()
        self.assertEqual(row["status"], "failed")
        self.assertIn("message_text", row["error"])
        self.assertEqual(jdb.get_vacancy(self.db, self.vid)["status"], V_DELIVERABLE)

    def test_deliver_rejects_empty_message(self):
        mcp.t_set_verdict(self.db, DRY, {"vacancy_id": self.vid, "verdict": "deliver",
                                         "reason": "подходит"})
        with self.assertRaises(ValueError):
            mcp.t_deliver(self.db, DRY, {"vacancy_id": self.vid, "profile_id": "evgeniy",
                                         "message_text": "   "})

    def test_company_status_roundtrip(self):
        mcp.t_set_company_status(self.db, DRY, {
            "name": "BadCorp Ltd", "status": C_BLACKLISTED,
            "reason": "скам", "evidence": "отзывы"})
        hit = mcp.t_check_company(self.db, DRY, {"name": "BADCORP"})
        self.assertTrue(hit["found"])
        self.assertEqual(hit["status"], C_BLACKLISTED)
        mcp.t_set_company_status(self.db, DRY, {
            "name": "BadCorp", "status": C_PROBLEMATIC, "reason": "пересмотрено"})
        hit = mcp.t_check_company(self.db, DRY, {"name": "BadCorp Ltd"})
        self.assertEqual(hit["status"], C_PROBLEMATIC)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM companies").fetchone()[0], 1)

    def test_blacklisted_company_suppresses_new_vacancies(self):
        mcp.t_set_company_status(self.db, DRY, {
            "name": "Alabuga", "status": C_BLACKLISTED, "reason": "чс"})
        vid2, _ = jdb.insert_vacancy(self.db, {
            "source": "s", "channel": "c", "title": "job", "company": "Алабуга",
            "link": "https://hh.ru/vacancy/77", "text": "job\n\nx"})
        self.assertEqual(jdb.get_vacancy(self.db, vid2)["status"], jdb.V_SUPPRESSED)

    def test_missing_message_delivery_fails_visibly(self):
        jdb.enqueue_delivery(self.db, self.vid, "evgeniy", "telegram:-100")  # no text
        out = mcp.drain_deliveries(self.db, DRY)
        self.assertEqual(out[0]["status"], "failed")
        self.assertIn("message_text", out[0]["error"])

    def test_failed_delivery_is_retried_once_its_backoff_elapsed(self):
        jdb.enqueue_delivery(self.db, self.vid, "evgeniy", "telegram:-100")  # no text yet
        self.assertEqual([o["status"] for o in mcp.drain_deliveries(self.db, DRY)], ["failed"])
        row = self.db.execute("SELECT status, attempts FROM deliveries").fetchone()
        self.assertEqual((row["status"], row["attempts"]), ("failed", 1))
        self.assertEqual(mcp.drain_deliveries(self.db, DRY), [])             # backoff not elapsed
        jdb.enqueue_delivery(self.db, self.vid, "evgeniy", "telegram:-100", message_text="текст")
        self.db.execute("UPDATE deliveries SET retry_at=0")
        self.db.commit()
        self.assertEqual([o["status"] for o in mcp.drain_deliveries(self.db, DRY)], ["sent"])
        self.assertEqual(mcp.drain_deliveries(self.db, DRY), [])

    def test_telegram_text_truncation(self):
        long = "х" * 5000
        text = mcp.telegram_text(long, link="https://x.example/1")
        self.assertLessEqual(len(text.encode("utf-16-le")), 4096)
        self.assertTrue(text.endswith("https://x.example/1"))
        short = "коротко"
        self.assertEqual(mcp.telegram_text(short), "коротко")


if __name__ == "__main__":
    unittest.main()
