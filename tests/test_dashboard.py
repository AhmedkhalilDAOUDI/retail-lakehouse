import tempfile
import unittest
from pathlib import Path
from retail_lakehouse.dashboard import normalize, render


class DashboardTest(unittest.TestCase):
    def setUp(self):
        self.summary = dict(transactions=2, units_sold=3, revenue_mad="36.75", store_groups=1)
        self.row = dict(sale_date="2026-12-21", store_id="CAS01", city="Casablanca",
                        transaction_count=2, units_sold=3, revenue_mad="36.75")

    def validate(self, rows):
        return normalize(rows, "2026-12-21", ("sale_date", "store_id", "city"),
                         self.summary, "store_groups")

    def test_exact_reconciliation(self):
        self.assertEqual(self.validate([self.row]), [self.row])

    def test_incorrect_totals_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "reconcile"):
            self.validate([dict(self.row, revenue_mad="36.74")])

    def test_duplicate_groups_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.validate([self.row, self.row])

    def test_wrong_date_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "date"):
            self.validate([dict(self.row, sale_date="2026-12-20")])

    def test_snapshot_escapes_script_and_exports_csv(self):
        row = dict(self.row, city="</script><script>bad()</script>")
        with tempfile.TemporaryDirectory() as folder:
            path = render({"stores": [row], "products": []}, folder)
            html = path.read_text()
            self.assertNotIn("</script><script>bad()", html)
            self.assertIn('\\u003c/script>', html)
            self.assertIn("36.75", (Path(folder) / "stores.csv").read_text())
            self.assertNotIn("/* __CHART_JS__ */", html)


if __name__ == "__main__":
    unittest.main()
