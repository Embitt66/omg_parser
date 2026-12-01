import asyncio
import json
import tempfile
import time
import types
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

import boards
import jobwatch_db as jdb
from boards import a_qtforum
from jobwatch_common import KeywordFilter, MatchFilter, Profile, _compile

QT_RSS = """<rss version="2.0"><channel>
<item>
  <title>iQlance Hiring Software Developers in Dallas, TX</title>
  <link>https://forum.qt.io/topic/165115/iqlance-hiring</link>
  <pubDate>Tue, 24 Nov 2026 17:20:44 GMT</pubDate>
  <author>bas_kooijman</author>
  <description>&lt;p&gt;Hi, I am very interested and would be willing to relocate...&lt;/p&gt;</description>
</item>
<item>
  <title>Qt job wanted by a reader</title>
  <link>https://forum.qt.io/topic/160000/job-wanted</link>
  <pubDate>Mon, 23 Nov 2026 10:00:00 GMT</pubDate>
  <author>somebody</author>
  <description>&lt;p&gt;body of that topic&lt;/p&gt;</description>
</item>
</channel></rss>"""


def qt_page(op_text, op_author="Ryan Mitchell", replies=()):
    answers = [{"text": "<p>%s</p>" % t, "author": {"name": a}} for a, t in replies]
    ld = {"@context": "https://schema.org", "@type": "QAPage", "mainEntity": {
        "@type": "Question", "name": "t",
        "text": "<p>%s</p>" % op_text,
        "dateCreated": "2026-09-24T13:09:03.048Z",
        "author": {"name": op_author},
        "suggestedAnswer": answers}}
    return '<html><head><script type="application/ld+json">%s</script></head></html>' \
        % json.dumps(ld)


class FakeHttp:
    def __init__(self, rss, topics):
        self.rss, self.topics = rss, topics
        self.fetched = []

    def xml(self, url):
        return ET.fromstring(self.rss)

    def get(self, url, accept="*/*", tries=3):
        self.fetched.append(url)
        if url not in self.topics:
            raise RuntimeError("no canned page for " + url)
        return self.topics[url].encode("utf-8")


class QtForumAdapterTests(unittest.TestCase):
    def test_op_and_replies_are_labeled_separately(self):
        http = FakeHttp(QT_RSS, {"https://forum.qt.io/topic/165115/iqlance-hiring": qt_page(
            "We are iQlance Solutions. We are currently looking to hire software developers.",
            replies=[("Bas Kooijman", "Hi, I am very interested. C++, Qt/QML, PHP.")])})
        items = a_qtforum(http)
        self.assertEqual(len(items), 2)
        r = items[0]
        self.assertIn("OP by Ryan Mitchell", r["text"])
        self.assertIn("We are iQlance Solutions", r["text"])
        self.assertIn("Replies in topic (other users, not the vacancy author)", r["text"])
        self.assertIn("- Bas Kooijman: Hi, I am very interested", r["text"])
        self.assertEqual(r["company"], "Ryan Mitchell")
        self.assertNotIn("_skip", r)

    def test_job_seeker_op_is_skipped_at_collection(self):
        http = FakeHttp(QT_RSS, {"https://forum.qt.io/topic/160000/job-wanted": qt_page(
            "Job wanted: I am seeking a role, 22 years of experience")})
        items = a_qtforum(http)
        r = [x for x in items if "job-wanted" in x["link"]][0]
        self.assertEqual(r["_skip"], "job seeker post")

    def test_fallback_labels_feed_description_as_latest_post(self):
        # topic page unavailable -> old behaviour, but honestly labeled
        http = FakeHttp(QT_RSS, {})
        items = a_qtforum(http)
        self.assertIn("Latest post in the topic (OP unavailable, may be a reply)",
                      items[0]["text"])
        self.assertIn("Hi, I am very interested", items[0]["text"])

    def test_seen_topics_are_not_fetched(self):
        http = FakeHttp(QT_RSS, {"https://forum.qt.io/topic/165115/iqlance-hiring": qt_page(
            "We are iQlance Solutions, hiring.")})
        with tempfile.TemporaryDirectory() as d:
            st = jdb.CollectorState(jdb.connect(Path(d) / "jobwatch.db"))
            st.mark_url("https://forum.qt.io/topic/165115/iqlance-hiring", "qtforum", "h", True)
            items = a_qtforum(http, st)
            st.db.close()
        self.assertEqual([i["link"] for i in items],
                         ["https://forum.qt.io/topic/160000/job-wanted"])
        self.assertEqual(http.fetched, ["https://forum.qt.io/topic/160000/job-wanted"])


class CollectorStateTests(unittest.TestCase):
    def test_failed_first_fetch_does_not_seed_source(self):
        with tempfile.TemporaryDirectory() as directory:
            state = jdb.CollectorState(jdb.connect(Path(directory) / "jobwatch.db"))
            self.assertFalse(state.seeded("source"))
            state.finish_source("source", False, err="temporary failure")
            self.assertFalse(state.seeded("source"))
            state.finish_source("source", True, count=1, seed=True)
            self.assertTrue(state.seeded("source"))
            state.finish_source("source", False, err="temporary failure")
            self.assertTrue(state.seeded("source"))
            state.db.close()


class FrozenFilter(MatchFilter):
    """Hand-made profiles that cycle() must not replace with the repo's files."""
    def reload(self, force: bool = False) -> bool:
        return False


class CycleTests(unittest.TestCase):
    """The closed pipeline: adapter -> hard filter -> state/jobwatch.db."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = jdb.connect(Path(self.tmp.name) / "jobwatch.db")
        now = time.time()
        for pid in ("evgeniy", "maksim"):
            self.db.execute("INSERT INTO profiles (id, name, created_at, updated_at) VALUES (?,?,?,?)",
                            (pid, pid, now, now))
        self.db.commit()
        self.st = jdb.CollectorState(self.db)
        self.flt = FrozenFilter()
        self.flt.profiles = [
            Profile(id="evgeniy", name="evgeniy", telegram=None,
                    filter=KeywordFilter(profile_id="evgeniy",
                                         strong=[(p, _compile(p)) for p in ("qml", r"rust\b")])),
            Profile(id="maksim", name="maksim", telegram=None,
                    filter=KeywordFilter(profile_id="maksim", strong=[("1[cс]", _compile("1[cс]"))])),
        ]

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    @staticmethod
    def item(link, title, body="Qt 6, QML, remote.", company="Nova"):
        return boards.rec("fake", "Fake", title, company, link, "2026-12-01T00:00:00+00:00",
                          "Remote", [], None, body)

    def run_cycle(self, items, dry_run=False, source="fake", adapter=None):
        def canned(http, *args):
            return [dict(r) for r in items]
        saved = boards.ADAPTERS
        boards.ADAPTERS = {source: adapter or canned}
        try:
            a = types.SimpleNamespace(only=[source], dry_run=dry_run)
            return asyncio.run(boards.cycle(a, self.flt, self.st))
        finally:
            boards.ADAPTERS = saved

    def rows(self, sql, *args):
        return [tuple(r) for r in self.db.execute(sql, args)]

    def test_first_poll_seeds_and_later_polls_store_live_matches(self):
        summary = self.run_cycle([self.item("https://x/1", "QML Developer"),
                                  self.item("https://x/3", "Party Planner", body="no tech here")])
        self.assertIn("2 items, 2 new, 1 match (SEEDED, archive only)", summary["fake"])
        self.assertTrue(self.st.seeded("fake"))
        # seeded match is archived for the agent but excluded from its default queue
        self.assertEqual(self.rows("SELECT link, origin, status FROM vacancies"),
                         [("https://x/1", "initial", jdb.V_MATCHED)])
        self.assertEqual(self.rows("SELECT profile_id, keywords FROM vacancy_profiles"),
                         [("evgeniy", '["qml"]')])
        self.assertEqual(self.rows("SELECT url, source, matched FROM seen_urls ORDER BY url"),
                         [("https://x/1", "fake", 1), ("https://x/3", "fake", 0)])

        summary = self.run_cycle([self.item("https://x/1", "QML Developer"),
                                  self.item("https://x/2", "1С программист", body="стажировка 1С"),
                                  self.item("https://x/3", "Party Planner", body="no tech here")])
        self.assertIn("3 items, 1 new, 1 match", summary["fake"])
        self.assertNotIn("SEEDED", summary["fake"])
        self.assertEqual(self.rows("SELECT link, origin, source, title, company FROM vacancies ORDER BY id"),
                         [("https://x/1", "initial", "fake", "QML Developer", "Nova"),
                          ("https://x/2", "live", "fake", "1С программист", "Nova")])
        self.assertEqual(self.rows("SELECT vacancy_id, profile_id FROM vacancy_profiles ORDER BY 1, 2"),
                         [(1, "evgeniy"), (2, "maksim")])
        self.assertEqual(jdb.pending_agent_vacancies(self.db)[0]["link"], "https://x/2")

        summary = self.run_cycle([self.item("https://x/1", "QML Developer")])
        self.assertIn("1 items, 0 new, 0 match", summary["fake"])

    def test_same_text_on_two_boards_is_stored_once(self):
        self.st.finish_source("a", True, seed=True)
        self.st.finish_source("b", True, seed=True)
        job = self.item("https://a/1", "QML Developer")
        self.run_cycle([job], source="a")
        summary = self.run_cycle([self.item("https://b/1", "QML Developer")], source="b")
        self.assertIn("1 items, 1 new, 0 match", summary["b"])
        self.assertEqual(self.rows("SELECT link FROM vacancies"), [("https://a/1",)])
        self.assertEqual(self.rows("SELECT url, matched FROM seen_urls ORDER BY url"),
                         [("https://a/1", 1), ("https://b/1", 0)])

    def test_dry_run_writes_nothing(self):
        summary = self.run_cycle([self.item("https://x/1", "QML Developer")], dry_run=True)
        self.assertIn("1 items, 1 new, 1 match", summary["fake"])
        self.assertFalse(self.st.seeded("fake"))
        self.assertEqual(self.rows("SELECT COUNT(*) FROM vacancies"), [(0,)])
        self.assertEqual(self.rows("SELECT COUNT(*) FROM seen_urls"), [(0,)])

    def test_failed_source_is_recorded_and_not_seeded(self):
        def broken(http, *args):
            raise RuntimeError("layout changed")
        summary = self.run_cycle([], adapter=broken)
        self.assertEqual(summary["fake"], "FAIL RuntimeError")
        self.assertFalse(self.st.seeded("fake"))
        self.assertEqual(self.rows("SELECT last_err FROM board_meta"), [("RuntimeError('layout changed')",)])
        # the next successful poll seeds normally
        self.run_cycle([self.item("https://x/1", "QML Developer")])
        self.assertTrue(self.st.seeded("fake"))
        self.assertIsNone(self.db.execute("SELECT last_err FROM board_meta").fetchone()[0])

    def test_skipped_items_are_marked_seen_without_match(self):
        self.st.finish_source("fake", True, seed=True)
        seeker = self.item("https://x/9", "Job wanted: QML dev")
        seeker["_skip"] = "job seeker post"
        summary = self.run_cycle([seeker])
        self.assertIn("1 items, 1 new, 0 match", summary["fake"])
        self.assertEqual(self.rows("SELECT url, matched FROM seen_urls"), [("https://x/9", 0)])
        self.assertEqual(self.rows("SELECT COUNT(*) FROM vacancies"), [(0,)])


if __name__ == '__main__':
    unittest.main()
