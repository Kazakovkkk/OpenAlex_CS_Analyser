import json
import os
import re
import unittest
from dataclasses import replace
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from openalex_report.cache import ReportCache, State
from openalex_report.periods import quarter_number
from openalex_report.report import report_data, write_report
from openalex_report.report_time import local_time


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


def emergence_fixture():
    weights = {
        20: [25, 25, 25, 25, 125, 125, 125, 125, 150, 150, 150, 150, 150, 150, 150, 150],
        21: [25, 25, 25, 25, 25, 25, 25, 600, 0, 0, 0, 0, 0, 0, 0, 0],
        22: [25, 25, 25, 25, 125, 125, 125, 125, 25, 25, 25, 25, 200, 200, 200, 200],
        23: [3, 3, 3, 750, 125, 125, 125, 125] + [0] * 8,
        24: [0] * 4 + [10, 20, 30, 40] + [0] * 8,
        25: [251] * 4 + [400] * 4 + [0] * 8,
    }
    periods = []
    for index in range(16):
        year, offset = divmod(index, 4)
        periods.append((2021 + year, offset + 1, "cs", 0, 100_000, 0))
        periods.extend((2021 + year, offset + 1, "topic", topic_id, series[index], 0)
                       for topic_id, series in weights.items())
    periods.extend([(2025, 1, "cs", 0, 100_000, 0), (2025, 1, "topic", 20, 100_000, 0)])
    return ReportCache(
        State(1, date(2025, 4, 14), None, 1, "idle", analysis_data_version=1,
              analysis_snapshot_date=date(2025, 4, 14)), periods, [], [],
        [(topic_id, f"Тема {topic_id}", 1701, "Направление") for topic_id in weights],
    )


class ReportTests(unittest.TestCase):
    def test_emergence_and_validation_share_the_rule_and_exclude_preliminary_quarter(self):
        data = report_data(emergence_fixture())["emergence"]
        self.assertEqual([item["id"] for item in data["current"]["candidates"]], [22])
        self.assertEqual(data["current"]["candidates"][0]["recentShare"], 0.002)
        self.assertEqual([item["year"] for item in data["years"]], [2022])
        year = data["years"][0]
        self.assertEqual([item["id"] for item in year["candidates"]], [20, 22])
        self.assertEqual([item["sustained"] for item in year["candidates"]], [True, False])
        self.assertEqual([item["id"] for item in year["reference"]], [20, 22])
        self.assertEqual(year["baselineSuccesses"], 1)
        self.assertEqual(data["topicNames"][20], "Тема 20")

    def test_emergence_and_validation_skip_windows_with_missing_cs(self):
        cache = emergence_fixture()
        cache.periods.remove((2023, 4, "cs", 0, 100_000, 0))
        data = report_data(cache)["emergence"]
        self.assertIsNone(data["current"])
        self.assertEqual(data["years"], [])

    def test_emergence_ranks_with_organizations_and_shows_returning_topics_separately(self):
        cache = emergence_fixture()
        for quarter in range(1, 5):
            cache.periods.extend([
                (2020, quarter, "cs", 0, 100_000, 0),
                (2020, quarter, "topic", 20, 200, 0),
              (2020, quarter, "topic", 26, 210, 0),
              (2023, quarter, "topic", 26, 25, 0),
              (2024, quarter, "topic", 26, 200, 0),
            ])
        cutoff = quarter_number(2022, 4)
        current = quarter_number(2024, 4)
        cache = replace(cache, emergence_organizations=[
            (22, cutoff, 1, 6, 90.0, 450.0),
            (22, current, 1, 6, 90.0, 720.0),
        ])
        data = report_data(cache)["emergence"]
        year = next(item for item in data["years"] if item["year"] == 2022)
        self.assertEqual([item["id"] for item in year["candidates"]], [22])
        item, = data["current"]["candidates"]
        self.assertEqual([item["id"] for item in data["current"]["returning"]], [26])
        self.assertEqual(item["organizations"]["recentCount"], 6)
        self.assertTrue(item["organizations"]["comparable"])
        self.assertEqual(len(item["quarterShares"]), 8)
        self.assertEqual(item["quarterWeights"], [25] * 4 + [200] * 4)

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

    def test_default_export_uses_cached_version_and_creation_time(self):
        cache = report_fixture()
        with TemporaryDirectory() as folder, \
                patch("openalex_report.report.REPORT_DIR", Path(folder)), \
                patch("openalex_report.report.local_time") as clock:
            clock.side_effect = [datetime(2026, 12, 1, 23, 45, 18)] * 2 + [datetime(2026, 12, 1, 23, 45, 19)]
            previous = Path(folder).resolve() / "report-v3-2026-12-01_23-45-18.html"
            previous.write_text("previous", encoding="utf-8")
            first = write_report(cache)
            self.assertEqual(first, previous)
            self.assertIn("<!doctype html>", first.read_text(encoding="utf-8").lower())
            self.assertEqual(write_report(cache), first)
            second = write_report(cache)
            self.assertEqual(second.name, "report-v3-2026-12-01_23-45-19.html")
            self.assertEqual(set(first.parent.iterdir()), {first, second})

    def test_host_time_handles_windows_zone_transitions_and_fractional_offset(self):
        winter = datetime(2026, 1, 5, 3, 30, tzinfo=timezone.utc)
        summer = datetime(2026, 7, 5, 3, 30, tzinfo=timezone.utc)
        with patch.dict(os.environ, {"OPENALEX_HOST_TIMEZONE": "Eastern Standard Time",
                                     "OPENALEX_HOST_UTC_OFFSET": "-0400"}):
            self.assertEqual(local_time(winter).isoformat(), "2026-01-04T22:30:00-05:00")
            self.assertEqual(local_time(summer).isoformat(), "2026-07-04T23:30:00-04:00")
        with patch.dict(os.environ, {"OPENALEX_HOST_TIMEZONE": "Asia/Kathmandu", "OPENALEX_HOST_UTC_OFFSET": ""}):
            self.assertEqual(local_time(winter).isoformat(), "2026-01-05T09:15:00+05:45")
        with patch.dict(os.environ, {"OPENALEX_HOST_TIMEZONE": "unknown", "OPENALEX_HOST_UTC_OFFSET": "+0545"}):
            self.assertEqual(local_time(winter).isoformat(), "2026-01-05T09:15:00+05:45")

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
