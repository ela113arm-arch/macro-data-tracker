import io
import unittest
from datetime import date
import pandas as pd
from transport_fuel_sources.asia import _japan_rows, _japan_catalog

class JapanTransportTests(unittest.TestCase):
    def test_exact_overview_level_and_unit(self):
        rows = [
            ["データ年月", "区分名", "ガソリン量（kl）", "ジェット燃料油量（kl）", "軽油量（kl）"],
            ["202610", "払出合計（国内向販売を除く）", 1, 2, 3],
            ["202610", "国内向販売", 3477772, 442231, 2623883],
        ]
        buf = io.BytesIO()
        pd.DataFrame(rows).to_excel(buf, index=False, header=False, sheet_name="需給概要（時系列表）")
        result = _japan_rows(buf.getvalue(), date(2027, 1, 1))
        self.assertEqual(result, [{"date":"2026-10-01", "gasoline":3477772., "jet_fuel":442231., "diesel":2623883.}])

    def test_missing_unit_rejected(self):
        buf = io.BytesIO()
        pd.DataFrame([["データ年月","区分名","ガソリン量（t）","ジェット燃料油量（kl）","軽油量（kl）"]]).to_excel(
            buf, index=False, header=False, sheet_name="需給概要（時系列表）")
        with self.assertRaises(ValueError):
            _japan_rows(buf.getvalue(), date(2027, 1, 1))

    def test_catalog_only_final_product_month(self):
        html = """<div>石油統計 / 確報 調査年月 2026年10月 公開（更新）日 2026-12-14 製品月表
          <div><div><div><a href='/stat-search/file-download?statInfId=000040554647&amp;fileKind=0'>EXCEL</a></div></div></div></div>
          <div>石油統計 / 確報 調査年月 2026年10月 公開（更新）日 2026-12-14 時系列表
          <div><div><div><a href='/stat-search/file-download?statInfId=0000000&amp;fileKind=0'>EXCEL</a></div></div></div></div>"""
        found = _japan_catalog(html)
        self.assertEqual(list(found), ["2026-10-01"])
        self.assertIn("000040554647", found["2026-10-01"][1])

if __name__ == "__main__":
    unittest.main()
