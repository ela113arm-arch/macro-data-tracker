import unittest
from unittest.mock import patch
import pandas as pd
from transport_fuel_sources import us_canada as us


class EiaTransportFallbackTests(unittest.TestCase):
    def test_exact_workbook_keys(self):
        for pattern in ("{}", "PET.{}", "{}.M", "PET.{}.M"):
            raw = pd.DataFrame([["date"]*4, ["date", *[pattern.format(k) for k in us.EIA_MONTHLY_KEYS.values()]]])
            self.assertEqual(us._eia_series_columns(raw), {"gasoline":1,"jet_fuel":2,"diesel":3})
        for invalid in ("PET.MGFUPUS2.W", "NG.MGFUPUS2.M", "XMGFUPUS2"):
            raw = pd.DataFrame([["date"]*4, ["date",invalid,"MKJUPUS2","MDIUPUS2"]])
            with self.assertRaises(ValueError):
                us._eia_series_columns(raw)
        raw = pd.DataFrame([["date"]*5, ["date","MGFUPUS2","MGFUPUS2","MKJUPUS2","MDIUPUS2"]])
        with self.assertRaises(ValueError):
            us._eia_series_columns(raw)

    def test_older_history_tries_workbook(self):
        old = {"rows":[{"date":"2026-09-01"}],"source_urls":["https://www.eia.gov/old"]}
        new = {"rows":[{"date":"2026-10-01"}],"source_urls":["https://www.eia.gov/new"]}
        with patch.object(us,"_fetch_eia_histories",return_value=old), patch.object(us,"_fetch_eia_workbook",return_value=new), patch.object(us,"_fetch_eia_bulk") as bulk:
            result = us.fetch_united_states(None,minimum_month="2026-10-01")
        self.assertEqual(result["rows"],new["rows"])
        self.assertEqual([a["status"] for a in result["source_attempts"]],["older","ok"])
        bulk.assert_not_called()

    def test_errors_and_old_sources_fail_closed(self):
        old = {"rows":[{"date":"2026-09-01"}],"source_urls":["https://www.eia.gov/old"]}
        with patch.object(us,"_fetch_eia_histories",side_effect=ValueError("missing history")), patch.object(us,"_fetch_eia_workbook",side_effect=TimeoutError()), patch.object(us,"_fetch_eia_bulk",return_value=old):
            with self.assertRaises(ValueError) as raised:
                us.fetch_united_states(None,minimum_month="2026-10-01")
        self.assertEqual([a["status"] for a in raised.exception.source_attempts],["error","error","older"])
        self.assertEqual(raised.exception.source_attempts[-1]["latest_month"],"2026-09-01")


if __name__ == "__main__":
    unittest.main()
