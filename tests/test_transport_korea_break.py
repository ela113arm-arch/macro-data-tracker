import csv
import tempfile
import unittest
from datetime import date
from pathlib import Path

from scripts.update_transport_fuels import validated_rows, next_month

class KoreaAviationBreakTest(unittest.TestCase):
    def test_boundary_and_unaffected_series(self):
        # Synthetic contiguous history; October fixture matches observed KNOC
        # 2025/2026 raw levels. A complete 2027 January proves same-scope YoY
        # comparisons are not indefinitely disabled by the historical break.
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "source.csv"
            with path.open("w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=["date","native_unit","gasoline","jet_fuel","diesel"])
                w.writeheader()
                month = "2020-07-01"
                while month <= "2027-01-01":
                    jet = {"2025-10-01":3458,"2026-10-01":603}.get(month, 3000 if month < "2026-01-01" else 600)
                    w.writerow(dict(date=month,native_unit="thousand barrels",gasoline=8000,jet_fuel=jet,diesel=11000))
                    month = next_month(month)
            kr={r["date"]:r for r in validated_rows(path,"thousand barrels",date(2027,2,1),country="South Korea")}
            other={r["date"]:r for r in validated_rows(path,"thousand barrels",date(2027,2,1),country="Japan")}
            for month, row in kr.items():
                self.assertEqual(row["jet_fuel_mbd"],other[month]["jet_fuel_mbd"])
                self.assertEqual(row["gasoline_yoy_mbd"],other[month]["gasoline_yoy_mbd"])
                self.assertEqual(row["diesel_yoy_mbd"],other[month]["diesel_yoy_mbd"])
                if month.startswith("2026-"):
                    self.assertIsNone(row["jet_fuel_yoy_mbd"])
                    self.assertIsNone(row["net_yoy_mbd"])
                else:
                    self.assertEqual(row,other[month])
            self.assertAlmostEqual(other["2026-10-01"]["jet_fuel_yoy_mbd"],-0.09209677419354839)

if __name__ == "__main__":
    unittest.main()
