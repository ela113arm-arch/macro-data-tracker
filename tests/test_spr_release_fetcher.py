import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pandas as pd
import spr_release_fetcher as spr

class EmergencyExchangeTests(unittest.TestCase):
    def test_select_and_deduplicate(self):
        records = [
            {"posting_name": "2-FY26 SPR Oil Release No. 4", "status": "current", "source_url": "current", "doc_role": role}
            for role in ("request_for_proposal", "award_information")
        ]
        records += [
            {"posting_name": "FY26 SPR Oil Release No. 4", "status": "archive", "source_url": "archive", "doc_role": role}
            for role in ("request_for_proposal", "award_information")
        ]
        records += [
            {"posting_name": name, "status": "current", "source_url": name, "doc_role": role}
            for name in ("1-FY27 SPR Oil Release No. 1", "FY27 SPR Oil Release No. 2")
            for role in ("request_for_proposal", "award_information")
        ]
        for role in ("request_for_proposal", "award_information"):
            chosen = spr._emergency_documents(pd.DataFrame(records), role)
            self.assertEqual(set(chosen.tranche), {"FY26 SPR Oil Release No. 4", "FY27 SPR Oil Release No. 1"})
            self.assertEqual(len(chosen), 2)
            self.assertIn("current", list(chosen.source_url))

    def test_incomplete_index_fails_closed(self):
        d = pd.DataFrame([{"posting_name": "FY27 SPR Oil Release No. 1", "doc_role": "award_information", "status": "current"}])
        with self.assertRaisesRegex(RuntimeError, "Incomplete"):
            spr.build_award_data(d)
        with self.assertRaisesRegex(RuntimeError, "Incomplete"):
            spr.build_release_plan(d)

    def test_october_award_pdf_totals(self):
        text = """EXCHANGE OF UP TO 17 MILLION BARRELS OF CRUDE OIL
As of October 28, 2026, the following contracts for the exchange of 16,750,000 barrels
Gunvor USA – 4,600,000 barrels
Macquarie Commodities Trading US – 1,775,000 barrels
Phillips 66 Company – 1,350,000 barrels
Trafigura Trading LLC – 4,875,000 barrels
Vitol Inc. – 4,150,000 barrels"""
        b,a=spr.parse_award_pdf("FY27 SPR Oil Release No. 1","https://www.spr.doe.gov/",text)
        self.assertEqual(len(b),5)
        self.assertAlmostEqual(b.volume_mmbbl.sum(),16.75)
        self.assertEqual(a["award_total_mmbbl"],16.75)
        self.assertEqual(a["date"],"2026-10-28")

    def test_rfp_dates_and_wrapped_total(self):
        text="""C.1 SCOPE OF WORK
The Contractors shall take delivery up
to 17,000,000 barrels of sour Exchange Oil
Bryan Mound Sour 1,000,000 Nov-26 Bryan Mound 3,000,000 14.0%
Bryan Mound Sour 6,000,000 Dec-26 Bryan Mound 3,000,000 12.5%
Big Hill Sour 3,000,000 Dec-26 Big Hill 3,000,000 13.5%
Big Hill Sour 7,000,000 Jan-27 Big Hill 3,000,000 12.5%
SECTION D"""
        plan, total=spr.parse_rfp_plan("FY27 SPR Oil Release No. 1","https://www.spr.doe.gov/",text)
        self.assertEqual(total,17.0)
        self.assertAlmostEqual(plan.volume_mmbbl.sum(),total)
        self.assertEqual(plan.delivery_end.max(),"2027-01-31")

    @unittest.skipIf(spr.go is None, "Plotly not installed")
    def test_responsive_report_script_order(self):
        fig=spr.go.Figure(spr.go.Bar(x=[1],y=["Company"],orientation="h"))
        markup=spr._responsive_report_chart(fig)
        self.assertIn("spr-report-chart",markup)
        self.assertLess(markup.index("cdn.plot.ly"),markup.index("/static/mobile-charts.js"))
        self.assertLess(markup.index("/static/mobile-charts.js"),markup.index("Plotly.newPlot"))
        self.assertIn("viewport",spr.REPORT_HEAD)
        self.assertIn("/static/mobile-charts.css",spr.REPORT_HEAD)

if __name__=="__main__":
    unittest.main()
