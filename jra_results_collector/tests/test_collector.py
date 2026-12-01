import csv
import json
import os
from datetime import date
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from playwright.sync_api import sync_playwright

from jra_results_collector.__main__ import Target, collect, load_targets
from jra_results_collector.browser import AccessDenied, Browser, MENU
from jra_results_collector.parser import OutOfScope, ParseError, parse_result

FIXTURE = Path(__file__).with_name("fixtures") / "kyoto_20261129_r12.html"
TARGET = Target("202611290812", date(2026, 11, 29), "京都", 12)
HTML = FIXTURE.read_text(encoding="utf-8")


class ParserTests(unittest.TestCase):
    def test_finishes_payout_and_scratch(self):
        finishes, payouts = parse_result(HTML, TARGET.identity)
        self.assertEqual([row["horse_no"] for row in finishes],
                         [5, 3, 7, 11, 14, 4, 8, 10, 18, 6, 13, 9, 15, 1, 17, 2, 12, 16])
        self.assertEqual([row["finish_rank"] for row in finishes], [*range(1, 18), None])
        self.assertEqual(finishes[0]["final_popularity"], 2)
        self.assertIsNone(finishes[0]["final_win_odds"])
        self.assertEqual(finishes[-1]["status"], "scratched")
        self.assertEqual(payouts, [{"combination": "3-5-7", "payout_yen": 3540,
                                    "payout_status": "paid"}])

    def test_dead_heat_and_multiple_payouts(self):
        html = HTML.replace("<td>4</td><td></td><td>11", "<td>3</td><td></td><td>11")
        html = html.replace("3,540円</div>", "3,540円</div><div>3−5−11</div><div>8,600円</div>")
        finishes, payouts = parse_result(html, TARGET.identity)
        self.assertEqual([row["horse_no"] for row in finishes if row["dead_heat"]], [7, 11])
        self.assertEqual([payout["payout_yen"] for payout in payouts], [3540, 8600])

    def test_rejects_wrong_race_and_missing_payout(self):
        with self.assertRaises(OutOfScope):
            parse_result(HTML, ("2026-11-29", "東京", 12))
        with self.assertRaises(ParseError):
            parse_result(HTML.replace("3,540円", ""), TARGET.identity)


class CollectionTests(unittest.TestCase):
    def setUp(self):
        from tempfile import TemporaryDirectory

        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.args = SimpleNamespace(output=self.root / "results", delay=4, chromium=None)

    def test_csv_deduplicates_and_reports_invalid_rows(self):
        path = self.root / "targets.csv"
        path.write_text(
            "race_id,day,venue,race_no\n" + "202611290812,2026-11-29,京都,12\n" * 2
            + "202611290811,2026-11-29,京都,12\n",
            encoding="utf-8",
        )
        targets, issues = load_targets(path)
        self.assertEqual(targets, [TARGET])
        self.assertEqual(issues[0]["status"], "out_of_scope")

    @patch("jra_results_collector.__main__.sync_playwright")
    @patch("jra_results_collector.__main__.Browser")
    def test_resume_uses_cache_and_rebuilds_csv(self, mock_browser, playwright):
        mock_browser.return_value.fetch.return_value = MENU, HTML
        self.assertEqual(collect(self.args, [TARGET], []), 0)
        playwright.reset_mock()
        self.assertEqual(collect(self.args, [TARGET], []), 0)
        playwright.assert_not_called()
        with (self.args.output / "finishes.csv").open(encoding="utf-8", newline="") as stream:
            self.assertEqual(len(list(csv.DictReader(stream))), 18)

    @patch("jra_results_collector.__main__.time.sleep")
    @patch("jra_results_collector.__main__.sync_playwright")
    @patch("jra_results_collector.__main__.Browser")
    def test_stops_after_consecutive_denials(self, mock_browser, playwright, sleep):
        fetch = mock_browser.return_value.fetch
        fetch.side_effect = AccessDenied("HTTP 403")
        targets = [Target(f"2026112908{n:02}", TARGET.day, "京都", n) for n in (1, 2, 3)]
        self.assertEqual(collect(self.args, targets, []), 2)
        self.assertEqual(fetch.call_count, 2)
        sleep.assert_called_once_with(4)
        state = json.loads((self.args.output / "state.json").read_text(encoding="utf-8"))
        self.assertEqual((state["status"], state["reason"]), ("stopped", "HTTP 403"))

    @unittest.skipUnless(os.environ.get("JRA_TEST_CHROMIUM"), "Chromium path not configured")
    def test_browser_follows_only_selected_date_venue_and_race(self):
        pages = {
            "/keiba/": '<a href="/schedule">レース結果</a>',
            "/schedule": '''
                <div><h2>11月28日</h2><a href="/wrong-date">5回京都7日</a></div>
                <div><h2>11月29日</h2><a href="/wrong-venue">5回東京8日</a>
                <a href="/venue">5回京都8日</a></div>''',
            "/venue": '<a href="/wrong-race">1R</a><a href="/result">12レース</a>',
            "/result": HTML,
        }
        paths = []

        def serve(route):
            from urllib.parse import urlparse

            path = urlparse(route.request.url).path
            paths.append(path)
            route.fulfill(body=pages.get(path, ""), content_type="text/html; charset=utf-8")

        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(executable_path=os.environ["JRA_TEST_CHROMIUM"])
            try:
                page = browser.new_page()
                source = Browser(page)
                page.route("https://www.jra.go.jp/**", serve)
                url, html = source.fetch(TARGET)
                self.assertTrue(url.endswith("/result"))
                self.assertEqual(parse_result(html, TARGET.identity)[1][0]["payout_yen"], 3540)
            finally:
                browser.close()
        self.assertEqual(paths, ["/keiba/", "/schedule", "/venue", "/result"])
