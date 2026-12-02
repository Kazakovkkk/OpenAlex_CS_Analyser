import unittest

from openalex_report.emergence import OrganizationSignal, current_candidates
from openalex_report.emergence_experiment import evaluate_cut
from openalex_report.periods import PeriodGrid, quarter_number


class EmergenceExperimentTests(unittest.TestCase):
    def test_returning_topics_coverage_and_no_future_information_in_ranking(self):
        end = quarter_number(2022, 4)
        periods = range(end - 11, end + 9)
        weights = {
            ("topic", topic): dict(zip(periods, [old] * 4 + [prior] * 4 + [recent] * 4 + [future] * 8))
            for topic, old, prior, recent, future in (
                (1, 120, 50, 300, 100),
                (2, 0, 130, 240, 0),
                (3, 320, 150, 310, 200),
            )
        }
        grid = PeriodGrid(periods, dict.fromkeys(periods, 100_000), weights)
        candidates = current_candidates(grid, end)
        organizations = {(1, end): (2, 2, 180, 1080), (2, end): (1, 3, 468, 864)}
        outcome = evaluate_cut(grid, candidates, end, 2, organizations, historical=True)
        self.assertEqual(outcome["returning"], [3])
        self.assertEqual(outcome["comparable_organizations"], 2)
        self.assertEqual(outcome["growing_organizations"], 1)
        self.assertEqual(outcome["results"]["current"], {"topics": [1, 3], "confirmed": 2})
        self.assertEqual(outcome["results"]["history"], {"topics": [1, 2], "confirmed": 1})
        self.assertEqual(outcome["results"]["history_freshness_organizations"],
                         {"topics": [2, 1], "confirmed": 1})

        weights["topic", 2].update(dict.fromkeys(range(end + 1, end + 9), 400))
        revised = evaluate_cut(grid, candidates, end, 2, organizations, historical=True)
        for key, result in outcome["results"].items():
            self.assertEqual(result["topics"], revised["results"][key]["topics"])
        self.assertEqual(revised["results"]["history_freshness_organizations"]["confirmed"], 2)

    def test_organization_growth_requires_comparable_coverage(self):
        self.assertTrue(OrganizationSignal(2, 4, 0.70, 0.80).grows)
        self.assertFalse(OrganizationSignal(2, 4, 0.69, 0.70).grows)
        self.assertFalse(OrganizationSignal(2, 4, 0.75, 0.90).grows)
        self.assertFalse(OrganizationSignal(4, 4, 0.90, 0.95).grows)
