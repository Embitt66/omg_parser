import tempfile
import time
import unittest
from pathlib import Path

import jobwatch_db as jdb
from jobwatch_common import KeywordFilter, MatchFilter, Profile, _compile


def make_db():
    tmp = tempfile.TemporaryDirectory()
    db = jdb.connect(Path(tmp.name) / "jobwatch.db")
    return tmp, db


def add_profile(db, pid="evgeniy", name="Евгений"):
    now = time.time()
    db.execute("INSERT INTO profiles (id, name, created_at, updated_at) VALUES (?,?,?,?)",
               (pid, name, now, now))
    db.commit()


def vacancy_record(**over):
    rec = {
        "source": "himalayas", "channel": "Himalayas", "board": "Himalayas",
        "title": "Senior QML Developer", "company": "NovaLedger GmbH",
        "link": "https://jobs.novaledger.example/1", "date": "2026-11-28T10:00:00+00:00",
        "location": "Remote (worldwide)", "restrictions": "", "ru_ok": True,
        "salary": "90k-130k USD", "text": "Senior QML Developer\n\nQt 6.7, C++20, remote.",
    }
    rec.update(over)
    return rec


class SchemaTests(unittest.TestCase):
    def test_connect_is_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "jobwatch.db"
            db = jdb.connect(path)
            db.close()
            db = jdb.connect(path)          # second connect must not raise
            tables = {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertIn("vacancies", tables)
            self.assertIn("company_aliases", tables)
            mode = db.execute("PRAGMA journal_mode").fetchone()[0]
            self.assertEqual(mode.lower(), "wal")
            db.close()


class CompanyNormTests(unittest.TestCase):
    def test_norm_key_drops_legal_forms_and_normalizes(self):
        self.assertEqual(jdb.company_norm_key("NovaLedger GmbH"), "novaledger")
        self.assertEqual(jdb.company_norm_key("ООО «Алабуга»"), "алабуга")
        self.assertEqual(jdb.company_norm_key("Alabuga Start"), "alabuga start")
        self.assertEqual(jdb.company_norm_key("Ё-Лайт Technology Ltd"), "е лайт technology")
        self.assertEqual(jdb.company_norm_key("Tether.io"), "tether io")
        self.assertEqual(jdb.company_norm_key("   "), "")

    def test_norm_key_keeps_distinct_companies_apart(self):
        # conservative: only legal forms are dropped
        self.assertNotEqual(jdb.company_norm_key("Alabuga"), jdb.company_norm_key("Alabuga Start"))
        self.assertNotEqual(jdb.company_norm_key("Foo Bar"), jdb.company_norm_key("Foo"))

    def test_domain_key_skips_ats_platforms(self):
        self.assertEqual(jdb.domain_key("https://jobs.novaledger.example/x/1"),
                         "novaledger.example")
        self.assertEqual(jdb.domain_key("novaledger.example"), "novaledger.example")
        self.assertEqual(jdb.domain_key("https://boards.greenhouse.io/acme"), "")
        self.assertEqual(jdb.domain_key("not a url at all"), "")


class CompanyTests(unittest.TestCase):
    def setUp(self):
        self.tmp, self.db = make_db()

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_find_by_name_alias_and_domain(self):
        cid = jdb.upsert_company(self.db, canonical_name="NovaLedger GmbH",
                                 domain="https://novaledger.example/about")
        jdb.add_company_alias(self.db, cid, "Nova Ledger GmbH")
        self.assertTrue(jdb.find_company(self.db, "NovaLedger GmbH")["found"])
        self.assertTrue(jdb.find_company(self.db, "NOVALEDGER LTD")["found"])      # norm_key
        self.assertTrue(jdb.find_company(self.db, "Nova Ledger GmbH")["found"])    # alias
        self.assertEqual(jdb.find_company(self.db, domain="novaledger.example")["via"],
                         "domain")
        self.assertFalse(jdb.find_company(self.db, "NovaLedger GmbH Extra")["found"])

    def test_fuzzy_near_miss_is_not_found(self):
        jdb.upsert_company(self.db, canonical_name="Alabuga", status=jdb.C_BLACKLISTED)
        # near miss must NOT match: wrong suppression is worse than a missed one
        self.assertFalse(jdb.find_company(self.db, "Alabuga Start")["found"])

    def test_upsert_does_not_steal_domain(self):
        jdb.upsert_company(self.db, canonical_name="Foo", domain="foo.example")
        jdb.upsert_company(self.db, canonical_name="Bar", domain="https://foo.example/careers")
        row = self.db.execute("SELECT domain FROM companies WHERE norm_key='bar'").fetchone()
        self.assertIsNone(row["domain"])   # foo.example belongs to Foo
        self.assertEqual(jdb.find_company(self.db, domain="foo.example")["company"]["norm_key"],
                         "foo")

    def test_empty_status_argument_preserves_current_status(self):
        jdb.upsert_company(self.db, canonical_name="X", status=jdb.C_BLACKLISTED)
        jdb.upsert_company(self.db, canonical_name="X")           # re-run, no status
        row = self.db.execute("SELECT status FROM companies WHERE norm_key='x'").fetchone()
        self.assertEqual(row["status"], jdb.C_BLACKLISTED)

    def test_set_company_status_and_log(self):
        cid = jdb.upsert_company(self.db, canonical_name="Y")
        jdb.set_company_status(self.db, cid, jdb.C_PROBLEMATIC, reason="bad reviews",
                               source="agent")
        found = jdb.find_company(self.db, "Y")
        self.assertEqual(found["company"]["status"], jdb.C_PROBLEMATIC)
        self.assertEqual(found["company"]["reason"], "bad reviews")
        jdb.log_agent(self.db, "company_status", company_id=cid, data="problematic")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM agent_log").fetchone()[0], 1)


class VacancyTests(unittest.TestCase):
    def setUp(self):
        self.tmp, self.db = make_db()
        add_profile(self.db)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_insert_is_idempotent_by_link(self):
        vid1, created = jdb.insert_vacancy(self.db, vacancy_record())
        self.assertTrue(created)
        vid2, created2 = jdb.insert_vacancy(self.db, vacancy_record(link="https://jobs.novaledger.example/1"))
        self.assertEqual(vid1, vid2)
        self.assertFalse(created2)

    def test_blacklisted_company_suppresses_on_import(self):
        jdb.upsert_company(self.db, canonical_name="Алабуга", status=jdb.C_BLACKLISTED)
        vid, _ = jdb.insert_vacancy(self.db, vacancy_record(
            company="Алабуга", link="https://hh.ru/vacancy/9"))
        row = self.db.execute("SELECT status, company_id FROM vacancies WHERE id=?",
                              (vid,)).fetchone()
        self.assertEqual(row["status"], jdb.V_SUPPRESSED)
        self.assertIsNotNone(row["company_id"])

    def test_problematic_company_does_not_suppress(self):
        jdb.upsert_company(self.db, canonical_name="NovaLedger GmbH",
                           status=jdb.C_PROBLEMATIC)
        vid, _ = jdb.insert_vacancy(self.db, vacancy_record())
        status = self.db.execute("SELECT status FROM vacancies WHERE id=?", (vid,)).fetchone()
        self.assertEqual(status[0], jdb.V_MATCHED)

    def test_dedupe_hash_is_header_insensitive(self):
        h1 = jdb.dedupe_hash("T", "C", "T\n\nbody text")
        h2 = jdb.dedupe_hash("T", "C", "T @ C\nLocation: X\n\nbody text")
        self.assertEqual(h1, h2)

    def test_mark_vacancy_profiles_skips_unknown(self):
        vid, _ = jdb.insert_vacancy(self.db, vacancy_record())
        n = jdb.mark_vacancy_profiles(self.db, vid, ["evgeniy", "ghost"], ["qt"])
        self.assertEqual(n, 1)
        rows = self.db.execute("SELECT profile_id, keywords FROM vacancy_profiles").fetchall()
        self.assertEqual(rows[0]["profile_id"], "evgeniy")
        self.assertEqual(rows[0]["keywords"], '["qt"]')

    def test_pending_selection_and_retry_backoff(self):
        vid, _ = jdb.insert_vacancy(self.db, vacancy_record())
        jdb.insert_vacancy(self.db, vacancy_record(link="https://x.example/2"), origin="initial")
        self.assertEqual([v["id"] for v in jdb.pending_agent_vacancies(self.db)], [vid])
        jdb.set_vacancy_status(self.db, vid, jdb.V_AGENT_FAILED, last_error="boom",
                               bump_attempts=True, retry_in=3600)
        self.assertEqual(jdb.pending_agent_vacancies(self.db), [])        # backoff not elapsed
        jdb.set_vacancy_status(self.db, vid, jdb.V_AGENT_FAILED, retry_in=-1)
        self.assertEqual(len(jdb.pending_agent_vacancies(self.db)), 1)    # retriable now

    def test_set_vacancy_status_updates_verdict_fields(self):
        vid, _ = jdb.insert_vacancy(self.db, vacancy_record())
        jdb.set_vacancy_status(self.db, vid, jdb.V_DELIVERABLE, verdict="deliver",
                               verdict_reason="qt match", warning="on-call",
                               message_text="hello")
        v = jdb.get_vacancy(self.db, vid)
        self.assertEqual(v["verdict"], "deliver")
        self.assertEqual(v["warning"], "on-call")
        self.assertEqual(v["message_text"], "hello")


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp, self.db = make_db()
        add_profile(self.db)
        self.vid, _ = jdb.insert_vacancy(self.db, vacancy_record())

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_lifecycle_with_backoff(self):
        self.assertTrue(jdb.enqueue_delivery(self.db, self.vid, "evgeniy", "telegram:-100"))
        self.assertFalse(jdb.enqueue_delivery(self.db, self.vid, "evgeniy", "telegram:-100"))
        self.assertEqual(len(jdb.pending_deliveries(self.db)), 1)
        jdb.record_delivery_result(self.db, self.vid, "evgeniy", "telegram:-100",
                                   ok=False, error="HTTP 429")
        row = self.db.execute("SELECT * FROM deliveries").fetchone()
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["attempts"], 1)
        self.assertGreater(row["retry_at"], time.time())          # backoff scheduled
        self.assertEqual(jdb.pending_deliveries(self.db), [])     # not due yet
        jdb.record_delivery_result(self.db, self.vid, "evgeniy", "telegram:-100",
                                   ok=True, remote_id="55")
        row = self.db.execute("SELECT * FROM deliveries").fetchone()
        self.assertEqual(row["status"], "sent")
        self.assertEqual(row["remote_id"], "55")
        self.assertEqual(row["error"], None)


class DbFilterTests(unittest.TestCase):
    """DB-loaded filters must behave exactly like the file-based hard filter."""

    STRONG = ["qml", "c\\+\\+"]
    NICHE = ["casino"]
    TECH = ["developer"]
    NEGATIVE = ["\\#резюме"]

    def setUp(self):
        self.tmp, self.db = make_db()
        add_profile(self.db)
        for kind, patterns in (("strong", self.STRONG), ("niche", self.NICHE),
                               ("tech", self.TECH), ("negative", self.NEGATIVE)):
            for p in patterns:
                self.db.execute("INSERT INTO keywords VALUES ('evgeniy', ?, ?)", (kind, p))
        self.db.commit()

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def _file_filter(self):
        d = Path(self.tmp.name)
        files = {"strong.txt": self.STRONG, "niche.txt": self.NICHE,
                 "tech.txt": self.TECH, "negative.txt": self.NEGATIVE}
        for name, lines in files.items():
            (d / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
        flt = KeywordFilter.from_paths(profile_id="evgeniy", strong=d / "strong.txt",
                                       niche=d / "niche.txt", tech=d / "tech.txt",
                                       negative=d / "negative.txt")
        mf = MatchFilter()
        mf.profiles = [Profile(id="evgeniy", name="Евгений", telegram=None, filter=flt)]
        return mf

    def _same_behaviour(self, text):
        dbf = jdb.load_filters(self.db)
        return dbf.check(text), self._file_filter().check(text)

    def test_identical_check_semantics(self):
        cases = [
            "Senior QML developer wanted",            # strong hit
            "casino developer hiring",                # niche + tech
            "casino party tonight",                   # niche only -> no
            "#резюме ищу qml",                        # negative -> no
            "nothing relevant here",                  # no
            "",                                       # empty -> no
        ]
        for text in cases:
            db_result, file_result = self._same_behaviour(text)
            self.assertEqual(db_result, file_result, msg=repr(text))

    def test_board_check_header_semantics_preserved(self):
        text = "Junior Party Planner @ X\n\nwe need a casino developer"
        header = text.split("\n\n", 1)[0]
        dbf, ff = jdb.load_filters(self.db), self._file_filter()
        # niche+tech in body only -> boards reject it; plain check() accepts it
        self.assertEqual(dbf.board_check(text, header), ff.board_check(text, header))
        self.assertFalse(dbf.board_check(text, header)[0])
        self.assertTrue(dbf.check(text)[0])

    def test_loaded_patterns_match_source(self):
        flt = jdb.load_filters(self.db).profiles[0].filter
        self.assertEqual(sorted(p for p, _ in flt.strong), sorted(self.STRONG))
        self.assertEqual(sorted(p for p, _ in flt.negative), sorted(self.NEGATIVE))


class ConfigSyncTests(unittest.TestCase):
    """profiles.json + keywords_*.txt + employer_blacklist.txt -> the DB the agent reads."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = jdb.connect(Path(self.tmp.name) / "jobwatch.db")
        now = time.time()
        self.db.execute("INSERT INTO profiles (id, name, chat_id, preferences, created_at, updated_at)"
                        " VALUES ('evgeniy','Евгений',-100,'любит remote',?,?)", (now, now))
        self.db.commit()

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    @staticmethod
    def profile(pid, name, telegram, strong, negative=()):
        return Profile(id=pid, name=name, telegram=telegram,
                       filter=KeywordFilter(profile_id=pid,
                                            strong=[(p, _compile(p)) for p in strong],
                                            negative=[(p, _compile(p)) for p in negative]))

    def test_profiles_are_upserted_and_operator_fields_survive(self):
        flt = MatchFilter()
        flt.profiles = [self.profile("evgeniy", "Евгений П.", "zhenya", ["qml"], ["#резюме"]),
                        self.profile("maksim", "Максим", None, ["1[cс]"])]
        self.assertEqual(jdb.sync_profiles(self.db, flt.profiles), {"profiles": 2, "keywords": 3})
        row = self.db.execute("SELECT * FROM profiles WHERE id='evgeniy'").fetchone()
        self.assertEqual((row["name"], row["tg_username"], row["chat_id"], row["preferences"]),
                         ("Евгений П.", "zhenya", -100, "любит remote"))
        self.assertIsNone(self.db.execute("SELECT tg_username FROM profiles WHERE id='maksim'").fetchone()[0])
        self.assertEqual([tuple(r) for r in self.db.execute(
            "SELECT profile_id, kind, pattern FROM keywords ORDER BY 1, 2, 3")],
            [("evgeniy", "negative", "#резюме"), ("evgeniy", "strong", "qml"), ("maksim", "strong", "1[cс]")])

        # a changed file replaces the patterns instead of accumulating; a telegram name
        # removed from the file does not erase the one in the DB
        flt.profiles[0].filter.strong = [(r"rust\b", _compile(r"rust\b"))]
        flt.profiles[0].telegram = None
        jdb.sync_profiles(self.db, flt.profiles)
        self.assertEqual([r[0] for r in self.db.execute(
            "SELECT pattern FROM keywords WHERE profile_id='evgeniy' AND kind='strong'")], [r"rust\b"])
        self.assertEqual(self.db.execute("SELECT tg_username FROM profiles WHERE id='evgeniy'").fetchone()[0],
                         "zhenya")
        dbf = jdb.load_filters(self.db)
        self.assertEqual(dbf.profile("maksim").name, "Максим")
        self.assertEqual(dbf.profile("evgeniy").telegram, "zhenya")

    def test_blacklist_is_idempotent_and_the_file_wins(self):
        d = Path(self.tmp.name)
        bl = d / "blacklist.txt"
        bl.write_text("# Employers\nАлабуга\nAlabuga\nAlabuga Start\n", encoding="utf-8")
        flt = MatchFilter()
        flt.profiles = []
        self.assertEqual(jdb.sync_config(self.db, flt, blacklist_file=bl),
                         {"profiles": 0, "keywords": 0, "blacklisted": 2})   # алабуга ≡ alabuga
        self.assertEqual(jdb.find_company(self.db, "ООО «Алабуга»")["company"]["status"], jdb.C_BLACKLISTED)
        hit = jdb.find_company(self.db, "Alabuga Start")
        self.assertTrue(hit["found"])
        self.assertEqual(hit["company"]["status"], jdb.C_BLACKLISTED)
        self.assertEqual(jdb.sync_config(self.db, flt, blacklist_file=bl)["blacklisted"], 0)

        jdb.set_company_status(self.db, hit["company"]["id"], jdb.C_OK, source="agent")
        jdb.sync_config(self.db, flt, blacklist_file=bl)
        self.assertEqual(jdb.find_company(self.db, "Alabuga Start")["company"]["status"], jdb.C_BLACKLISTED)
        vid, _ = jdb.insert_vacancy(self.db, vacancy_record(company="Alabuga Start", link="https://hh.ru/vacancy/1"))
        self.assertEqual(jdb.get_vacancy(self.db, vid)["status"], jdb.V_SUPPRESSED)
        # a missing file is simply an empty list
        self.assertEqual(jdb.sync_config(self.db, flt, blacklist_file=d / "none.txt")["blacklisted"], 0)


class CollectorStateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "jobwatch.db"
        self.db = jdb.connect(self.path)
        self.st = jdb.CollectorState(self.db)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_url_and_text_marks_are_visible_to_other_processes(self):
        self.st.mark_url("https://x/1", "a", "h1", matched=True)
        self.st.mark_url("https://x/2", "a", "h2", matched=False)
        self.assertTrue(self.st.url_seen("https://x/1"))
        self.assertTrue(self.st.text_seen("h1"))
        self.assertFalse(self.st.text_seen("h2"))        # seen, but not a match: not registered as text
        other = jdb.CollectorState(jdb.connect(self.path))
        try:
            self.assertTrue(other.url_seen("https://x/2"))
            self.assertTrue(other.text_seen("h1"))
        finally:
            other.db.close()

    def test_telegram_monitor_bookkeeping(self):
        self.assertIsNone(self.st.get_last_id(-100))
        self.st.set_last_id(-100, 10)
        self.st.set_last_id(-100, 7)
        self.assertEqual(self.st.get_last_id(-100), 10)       # the poll cursor never moves back
        self.assertFalse(self.st.msg_seen(-100, 10))
        self.st.mark_msg(-100, 10)
        self.st.mark_msg(-100, 10)
        self.assertTrue(self.st.msg_seen(-100, 10))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM seen_msg").fetchone()[0], 1)
        self.st.set_channel("username:foo", chat_id=-100, title="Foo", status="joined")
        self.st.set_channel("username:foo", status="flood", error="FloodWait 60", retry_after=123.0)
        self.assertEqual(tuple(self.st.channel("username:foo")), (-100, "Foo", "flood", "FloodWait 60", 123.0))
        self.assertEqual(self.st.username_ids(), {-100: "foo"})


class DeliveryRetryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = jdb.connect(Path(self.tmp.name) / "jobwatch.db")
        now = time.time()
        self.db.execute("INSERT INTO profiles (id, name, created_at, updated_at) VALUES ('p','P',?,?)", (now, now))
        self.db.commit()
        self.vid, _ = jdb.insert_vacancy(self.db, vacancy_record())

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_failed_rows_are_due_again_after_their_backoff(self):
        jdb.enqueue_delivery(self.db, self.vid, "p", "telegram:-1", message_text="x")
        self.assertEqual(len(jdb.pending_deliveries(self.db)), 1)
        jdb.record_delivery_result(self.db, self.vid, "p", "telegram:-1", ok=False, error="HTTP 429")
        row = self.db.execute("SELECT status, attempts, retry_at FROM deliveries").fetchone()
        self.assertEqual((row["status"], row["attempts"]), ("failed", 1))
        self.assertEqual(jdb.pending_deliveries(self.db), [])                 # backoff (60s) not elapsed
        self.db.execute("UPDATE deliveries SET retry_at=0")
        self.db.commit()
        self.assertEqual(len(jdb.pending_deliveries(self.db)), 1)             # due again
        jdb.record_delivery_result(self.db, self.vid, "p", "telegram:-1", ok=True, remote_id="42")
        self.assertEqual(jdb.pending_deliveries(self.db), [])                 # sent: never again
        self.assertEqual(self.db.execute("SELECT status, remote_id, error FROM deliveries").fetchone()[0], "sent")


if __name__ == "__main__":
    unittest.main()
