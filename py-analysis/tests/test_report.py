import json
import os
import re
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from openalex_report.cache import ReportCache, State
from openalex_report.report import report_data, write_report


def report_fixture():
    return ReportCache(
        state=State(7, date(2027, 4, 14), None, 4, "idle", analysis_data_version=3,
                    analysis_snapshot_date=date(2026, 10, 14)),
        periods=[
            (2024, 0, "cs", 0, 100, 0), (2026, 0, "cs", 0, 200, 0),
            (2024, 0, "topic", 10, 20, 20), (2026, 0, "topic", 10, 50, 25),
            (2024, 1, "cs", 0, 70, 0), (2024, 3, "cs", 0, 30, 0),
            (2026, 2, "cs", 0, 60, 0), (2026, 3, "cs", 0, 100, 0), (2026, 4, "cs", 0, 40, 0),
            (2024, 1, "topic", 10, 15, 0), (2024, 3, "topic", 10, 5, 0),
            (2026, 2, "topic", 10, 20, 0), (2026, 3, "topic", 10, 30, 0),
        ],
        series=[("topic", 10, 0.2), ("topic", 11, 0.05)],
        bursts=[
            ("topic", 10, 1, 2024, 1, 2024, 3, 2024, 1, 15 / 70, 15, 0, 0, 0, 0, 0, 10, 20),
            ("topic", 10, 2, 2026, 2, 2026, 3, 2026, 2, 20 / 60, 20, 0, 0.2, 30, 0, 0, 0, 0),
        ],
        topics=[(10, "Анализ </script>", 11, "Системы"), (11, "Стабильная тема", 11, "Системы")],
    )


class ReportTests(unittest.TestCase):
    def test_intervals_and_calendar_are_available_before_browser_filters(self):
        data = report_data(report_fixture())
        self.assertEqual(data["version"], "3")
        self.assertEqual(data["snapshot"], "2026-10-14")
        self.assertEqual(data["years"], [2024, 2025, 2026])
        self.assertNotIn(2025, data["annualCs"])
        self.assertEqual(data["quarters"][-1], data["preliminaryQuarter"])
        self.assertNotIn(data["preliminaryQuarter"] + 1, data["quarterlyCs"])
        self.assertEqual(len(data["growth"]["topic"]), 2)
        older, fresh = data["growth"]["topic"][0]["bursts"]
        self.assertAlmostEqual(older["share"], 20 / 100)
        self.assertFalse(older["fresh"])
        self.assertEqual(older["fwci"], 0)
        self.assertEqual(older["venueCoverage"], 0)
        self.assertIsNone(older["hhi"])
        self.assertTrue(fresh["fresh"])
        self.assertAlmostEqual(fresh["share"], 50 / 160)
        self.assertIsNone(fresh["venueCoverage"])
        self.assertIsNone(fresh["fwci"])

    def test_embedded_json_roundtrips_names_and_has_no_external_assets(self):
        with TemporaryDirectory() as folder:
            path = write_report(report_fixture(), Path(folder) / "report.html")
            html = path.read_text(encoding="utf-8")
            content = re.search(r'<script type="application/json" id="report-data">(.*?)</script>', html).group(1)
            self.assertNotIn("<", content)
            self.assertEqual(json.loads(content)["annual"]["topic"][0]["name"], "Анализ </script>")
            self.assertNotRegex(html, r"<(?:script|link)\b[^>]+(?:src|href)=")
            self.assertEqual(len(list(path.parent.iterdir())), 1)

    def test_existing_report_survives_missing_confirmation_or_failed_replace(self):
        with TemporaryDirectory() as folder:
            destination = Path(folder) / "results" / "report.html"
            write_report(report_fixture(), destination)
            previous = destination.read_bytes()
            with self.assertRaises(FileExistsError):
                write_report(report_fixture(), destination)
            with patch.object(Path, "replace", side_effect=OSError("test replace failure")):
                with self.assertRaises(OSError):
                    write_report(report_fixture(), destination, replace_existing=True)
            self.assertEqual(destination.read_bytes(), previous)
            self.assertEqual(list(destination.parent.iterdir()), [destination])

    @unittest.skipUnless(os.environ.get("OPENALEX_TEST_BROWSER"), "requires Playwright and a browser channel")
    def test_offline_growth_range_expands_to_historic_years(self):
        from playwright.sync_api import expect, sync_playwright

        cache = report_fixture()
        cache.periods.extend([
            (1990, 0, "cs", 0, 100, 0),
            (1990, 1, "cs", 0, 60, 0),
            (1996, 3, "cs", 0, 60, 0), (1996, 3, "topic", 10, 35, 0),
            (1997, 1, "cs", 0, 60, 0), (1997, 1, "topic", 10, 40, 0),
        ])
        cache.bursts.append(
            ("topic", 10, 3, 1996, 3, 1998, 2, 1997, 1, 40 / 60, 40, 0.1, 0.2, 75, 1, 1, 75, 75)
        )

        with TemporaryDirectory() as folder, sync_playwright() as playwright:
            report_url = write_report(cache, Path(folder) / "historical report.html").as_uri()
            browser = playwright.chromium.launch(channel=os.environ["OPENALEX_TEST_BROWSER"])
            try:
                page = browser.new_context(offline=True, viewport={"width": 1280, "height": 950}).new_page()
                requests = []
                page.on("request", lambda request: requests.append(request.url))
                page.goto(report_url)
                page.locator("#growth-tab").click()

                start = page.locator("#growth-year-start")
                end = page.locator("#growth-year-end")
                expect(start).to_have_value("1997")
                expect(end).to_have_value("2026")
                historical = page.get_by_role("button", name="1996 Q3 — 1998 Q2")
                clipped_left = historical.evaluate("band => parseFloat(band.style.left)")

                start.select_option("1995")
                end.select_option("1999")
                expect(historical).to_be_visible()
                self.assertGreater(historical.evaluate("band => parseFloat(band.style.left)"), clipped_left)
                historical.focus()
                expect(page.locator("#growth-chart-tooltip")).to_contain_text("1996 Q3 — 1998 Q2")

                start.select_option("1990")
                end.select_option("1995")
                expect(historical).to_have_count(0)
                expect(page.locator("#growth-options .category-count").first).to_have_text("0")
                self.assertEqual(requests, [report_url])
            finally:
                browser.close()
