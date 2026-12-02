import os
import unittest
from datetime import date, datetime, timezone
from uuid import uuid4

from openalex_report.analysis import BURST_BOUNDS, find_bursts, read_sql, rebuild_analysis, weighted_median
from openalex_report.cache import read_confirmed_cache, read_state, refresh_analysis
from openalex_report.kleinberg import burst_states
from openalex_report.periods import last_completed_quarter, period_grid, quarter_number, year_and_quarter
from openalex_report.report import report_data
from openalex_report.services import clickhouse_client
from test_launcher import development_settings


class KleinbergTests(unittest.TestCase):
    def test_short_sustained_and_gradual_growth(self):
        for weights, expected_start, expected_end in (
            ([10, 10, 10, 140, 10, 10, 10], 3, 3),
            ([10, 10, 10, 140, 140, 140], 3, 5),
            ([10, 10, 15, 20, 35, 75, 120], 5, 6),
        ):
            with self.subTest(weights=weights):
                states = burst_states([(500, weight) for weight in weights], sum(weights) / (500 * len(weights)), 1.5, 1.0)
                self.assertEqual([i for i, state in enumerate(states) if state],
                                 list(range(expected_start, expected_end + 1)))

    def test_constant_and_degenerate_backgrounds(self):
        for weight in (0, 20, 100):
            with self.subTest(weight=weight):
                self.assertEqual(burst_states([(100, weight)] * 8, weight / 100, 1.5, 1.0), [0] * 8)

    def test_gap_inside_burst_and_earliest_peak(self):
        rows = []
        for year, quarter, weight in [(2024, 1, 2), (2024, 2, 2), (2024, 3, 70),
                                      (2025, 1, 70), (2025, 2, 2), (2025, 3, 2), (2025, 4, 99)]:
            rows.extend([(year, quarter, "cs", 0, 100, 0), (year, quarter, "topic", 1, weight, weight)])
        last_quarter = last_completed_quarter(date(2025, 10, 14))
        grid = period_grid(rows, quarterly_through=last_quarter)
        series, bursts = find_bursts(grid, 1.5, 1.0)
        self.assertEqual(series, [("topic", 1, 148 / 600)])
        self.assertEqual(len(bursts), 1)
        burst = bursts[0]
        self.assertEqual(burst.bounds, ("topic", 1, 1, 2024, 3, 2025, 1))
        self.assertEqual(year_and_quarter(burst.peak), (2024, 3))
        self.assertEqual(burst.pre_burst_share, 0.02)
        self.assertIsNone(grid.points(("topic", 1))[3].share)

    def test_admission_and_background_keep_fractional_weights(self):
        rows = [
            (2025, 1, "cs", 0, 50.25, 0), (2025, 3, "cs", 0, 50.25, 0),
            (2025, 1, "topic", 1, 14.7, 0), (2025, 3, "topic", 1, 15.2, 0),
            (2025, 1, "subfield", 1, 14.25, 0), (2025, 3, "subfield", 1, 16, 0),
            (2025, 1, "topic", 2, 30.0, 0),
        ]
        grid = period_grid(rows, quarterly_through=quarter_number(2025, 3))
        series, _ = find_bursts(grid, 1.5, 1.0)
        self.assertEqual(series, [("subfield", 1, 30.25 / 100.5), ("topic", 2, 30 / 100.5)])
        self.assertIsNone(grid.points(("topic", 2))[1].share)
        self.assertEqual(grid.points(("topic", 2))[2].share, 0.0)

    def test_annual_gap_and_fwci(self):
        grid = period_grid([(2020, 0, "cs", 0, 3, 0), (2022, 0, "cs", 0, 1, 0)])
        self.assertEqual([point.cs for point in grid.points(("cs", 0))], [3, 0, 1])
        self.assertEqual(weighted_median([(1.0, 2.0), (0.0, 2.0)]), (0.0, 4.0))
        self.assertEqual(weighted_median([]), (0.0, 0.0))


@unittest.skipUnless(os.environ.get("OPENALEX_TEST_CLICKHOUSE") == "1", "requires seeded local ClickHouse")
class AnalysisIntegrationTests(unittest.TestCase):
    def test_shared_corpus_and_weights_follow_go_contract(self):
        settings = development_settings()
        settings["writer"] = {
            "user": "local_admin",
            "password": os.environ.get("OPENALEX_LOCAL_ADMIN_PASSWORD", "openalex-local-admin"),
        }
        database = f"openalex_weights_test_{uuid4().hex}"
        older = datetime(2024, 2, 1, tzinfo=timezone.utc)
        newer = datetime(2024, 2, 2, tzinfo=timezone.utc)

        def work(work_id, topics, scores, *, primary=0, full_date=20240115, field=17,
                 version=older, source=11, kind="article", retracted=False):
            return (work_id, version, kind, field, retracted, 2024, full_date, primary,
                    topics, scores, source, "journal", float(work_id), True)

        with clickhouse_client(settings, "writer") as client:
            client.execute(f"CREATE DATABASE {database}")
            try:
                for table in ("works", "dim_topics", "cache_period"):
                    client.execute(f"CREATE TABLE {database}.{table} AS openalex.{table}")
                client.execute(f"USE {database}")
                client.execute("INSERT INTO dim_topics VALUES", [
                    (101, "First", 1703, "Shared"), (102, "Second", 1703, "Shared"),
                    (103, "Fallback", 1712, "Other"), (104, "Non-CS", 2201, "Engineering"),
                ])
                client.execute("INSERT INTO works (work_id, source_updated_at, type, primary_field_id, is_retracted, "
                               "publication_year, publication_date, primary_topic_id, topic_ids, topic_scores, "
                               "primary_source_id, primary_source_type, fwci, has_fwci) VALUES", [
                    work(1, [101], [1], full_date=0),
                    work(2, [0, 101, 102], [1, 0, 0.7]),
                    work(3, [0, 101, 102], [1, 0, 0], source=22),
                    work(4, [0], [1], primary=103, source=33),
                    work(5, [101, 101, 102, 104, 999], [0.25, 1, 0.75, 0.5, 0.5], full_date=20240101),
                    work(6, [102, 102, 101], [0, 0.75, 0.5], source=22),
                    work(7, [101], [1], source=99),
                    work(7, [101], [1], field=0, version=newer, source=99),
                    work(8, [102], [1], source=99),
                    work(8, [0], [1], version=newer, source=99),
                    work(9, [101], [1], retracted=True, source=99),
                    work(10, [102], [1], kind="book", source=99),
                    work(11, [104, 999], [1, 1], primary=103),
                ], settings={"optimize_on_insert": 0})
                self.assertEqual(client.execute(
                    "SELECT work_id, count() FROM works WHERE work_id IN (7, 8) GROUP BY work_id ORDER BY work_id"
                ), [(7, 2), (8, 2)])
                self.check_period_and_burst_weights(client)
            finally:
                client.execute(f"DROP DATABASE {database} SYNC")

    def check_period_and_burst_weights(self, client):
        weighted = read_sql("weighted_works")
        client.execute("INSERT INTO cache_period\n" + weighted + read_sql("period_topics"))
        client.execute("INSERT INTO cache_period\n" + read_sql("period_subfields"))
        periods = {
            (quarter, kind, category): (weight, share)
            for quarter, kind, category, weight, share in client.execute(
                "SELECT quarter, category_type, category_id, weight, share_percent FROM cache_period WHERE year = 2024"
            )
        }
        self.assertEqual({key: value[0] for key, value in periods.items()}, {
            (0, "cs", 0): 5.5, (1, "cs", 0): 4.125,
            (0, "topic", 101): 3.125, (1, "topic", 101): 2.03125,
            (0, "topic", 102): 1.375, (1, "topic", 102): 1.09375,
            (0, "topic", 103): 1.0, (1, "topic", 103): 1.0,
            (0, "subfield", 1703): 4.5, (1, "subfield", 1703): 3.125,
            (0, "subfield", 1712): 1.0, (1, "subfield", 1712): 1.0,
            **{(quarter, kind, category): weight for quarter in (2, 3, 4) for kind, category, weight in (
                ("cs", 0, 0.125), ("topic", 101, 0.03125), ("topic", 102, 0.09375), ("subfield", 1703, 0.125),
            )},
        })
        self.assertAlmostEqual(periods[0, "topic", 101][1], 100 * 3.125 / 5.5)
        self.assertAlmostEqual(periods[1, "topic", 101][1], 100 * 2.03125 / 4.125)
        geography = client.execute(weighted + read_sql("geography"), {
            "topic_ids": (101,), "last_quarter": quarter_number(2024, 4),
        })
        self.assertEqual({(topic, period, kind, code, name): weight
                          for topic, period, kind, code, name, weight in geography}, {
            (101, quarter_number(2024, quarter), "total", "", ""): periods[quarter, "topic", 101][0]
            for quarter in (1, 2, 3, 4)
        })

        categories = [("topic", 101), ("topic", 102), ("topic", 103), ("subfield", 1703)]
        bounds_categories = [*categories, ("topic", 104), ("subfield", 2201)]
        bounds = [{"name": "burst_bounds", "structure": BURST_BOUNDS,
                   "data": [(kind, category, 1, 2024, 1, 2024, 1) for kind, category in bounds_categories]}]
        burst_sql = weighted + read_sql("burst_works")
        params = {"fresh_from": quarter_number(2024, 2)}
        venues = client.execute(burst_sql + read_sql("burst_venues"), params, external_tables=bounds)
        self.assertEqual({(kind, category): (venue_weight, total_weight)
                          for kind, category, _, _, venue_weight, _, total_weight in venues}, {
            (kind, category): (periods[1, kind, category][0],) * 2 for kind, category in categories
        })
        self.assertAlmostEqual(next(row[3] for row in venues if row[:2] == ("subfield", 1703)), 337 / 625)
        fwci = client.execute(burst_sql + read_sql("burst_fwci"), params, external_tables=bounds)
        self.assertEqual({(kind, category, value): weight for kind, category, _, value, weight in fwci}, {
            ("topic", 101, 3.0): 1.0, ("topic", 101, 5.0): 0.03125, ("topic", 101, 6.0): 1.0,
            ("topic", 102, 2.0): 1.0, ("topic", 102, 5.0): 0.09375,
            ("topic", 103, 4.0): 1.0,
            ("subfield", 1703, 2.0): 1.0, ("subfield", 1703, 3.0): 1.0,
            ("subfield", 1703, 5.0): 0.125, ("subfield", 1703, 6.0): 1.0,
        })

    def test_seeded_clickhouse_aggregates_bursts_and_cache_hit(self):
        settings = development_settings()
        with clickhouse_client(settings, "reader") as reader:
            state = read_state(reader)

        def rebuild(writer, current):
            nonlocal summary
            summary = rebuild_analysis(writer, current)

        summary = None
        _, published = refresh_analysis(settings, lambda _: None, rebuild, confirmed=state)
        cache = read_confirmed_cache(settings, published)
        self.assertEqual(summary, (len(cache.series), len(cache.bursts)))
        if any(topic[0] == 202 for topic in cache.topics):
            self.check_demo(cache)
        else:
            self.check_regression(cache)
        reused = read_confirmed_cache(settings, published)
        self.assertEqual(reused.state, cache.state)

    def check_demo(self, cache):
        report = report_data(cache)
        self.assertEqual(report["years"], list(range(2017, 2027)))
        self.assertEqual(len(report["annual"]["topic"]), 12)
        self.assertEqual(len(report["annual"]["subfield"]), 6)
        self.assertEqual(set(report["annualCs"]), set(report["years"]))
        self.assertEqual(set(report["quarters"]), set(report["quarterlyCs"]))
        self.assertEqual(len(report["quarters"]), 39)
        self.assertLess(max(row[5] for row in cache.periods if row[1:3] == (0, "topic")), 25)
        topics = {row["id"]: row for row in report["growth"]["topic"]}
        self.assertEqual(topics[201]["bursts"], [])
        early, later = topics[202]["bursts"]
        self.assertLess(early["start"], early["end"])
        self.assertLess(early["end"], later["start"])
        self.assertLess(later["start"], later["end"])
        self.assertGreater(early["hhi"], 0.25)
        self.assertLess(later["hhi"], 0.25)
        self.assertLess(early["fwci"], 0.8)
        self.assertGreater(later["fwci"], 0.8)
        self.assertTrue(any(burst["fresh"] for burst in topics[205]["bursts"]))

    def check_regression(self, cache):
        cs = {(row[0], row[1]): row[4] for row in cache.periods if row[2] == "cs"}
        self.assertEqual(sum(count for (year, quarter), count in cs.items() if quarter == 0), 2220)
        self.assertEqual(cs[2024, 0], 401)
        self.assertEqual(cs[2020, 1], 99)
        self.assertIn((2026, 4), cs)
        self.assertNotIn((2021, 3), cs)
        self.assertNotIn((2022, 0), cs)
        self.assertTrue(any(row[:2] == ("topic", 101) for row in cache.series))
        self.assertFalse(any(row[:2] == ("topic", 101) for row in cache.bursts))
        self.assertTrue(any(row[:2] == ("topic", 103) and abs(row[12] - 1) < 1e-10 for row in cache.bursts))
        self.assertTrue(any(row[:2] == ("topic", 102) and row[-2] > 0 for row in cache.bursts))
        self.assertTrue(any(row[:2] == ("topic", 104) and row[3:7] == (2026, 2, 2026, 3)
                            and row[-1] == 0 for row in cache.bursts))
