import unittest

from openalex_report.geography import analyze_geography


class GeographyTests(unittest.TestCase):
    def test_sustained_arrivals_missing_quarters_and_boundary_status(self):
        rows = [(q, kind, "", "", 100) for q in (10, 11, 13, 14, 15) for kind in ("total", "loaded")]
        rows += [(q, "country", code, "", weight) for q, code, weight in (
            (10, "US", 20), (11, "US", 25), (11, "GB", 26), (13, "GB", 25),
            (14, "CA", 20), (15, "CA", 25), (15, "JP", 21),
        )]
        rows += [(10, "institution", "42", "Example University", 20), (11, "institution", "42", "", 15)]
        data = analyze_geography(rows, 15)
        self.assertTrue(data["ready"])
        self.assertEqual([(r["code"], r["period"], r["status"]) for r in data["arrivals"]],
                         [("US", 10, "ongoing"), ("CA", 14, "confirmed"), ("JP", 15, "pending")])
        self.assertEqual(data["coverage"][0]["country"], 0.2)
        self.assertEqual(data["institutions"], [{"id": "42", "name": "Example University", "weight": 35}])

    def test_old_rows_and_processed_rows_without_affiliations_are_distinguished(self):
        rows = [(10, "total", "", "", 10), (10, "loaded", "", "", 9)]
        self.assertEqual(analyze_geography(rows, 11), {"ready": False})
        rows[-1] = (10, "loaded", "", "", 10)
        data = analyze_geography(rows, 11)
        self.assertTrue(data["ready"])
        self.assertEqual(data["coverage"][0]["country"], 0)
        self.assertEqual(data["arrivals"], [])
