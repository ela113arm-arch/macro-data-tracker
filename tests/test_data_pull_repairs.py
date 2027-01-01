import unittest
import pandas as pd
from forecast_rules import tuesday_brent_prices, weekly_wti_positions
from eia_days_supply import parse_history, make_days_supply, SERIES

class PullRepairs(unittest.TestCase):
    def test_price_calendar_excludes_cot_dates_and_holiday_gaps(self):
        frame=pd.DataFrame({'date':['2026-12-14','2026-12-15','2026-12-16','2026-12-22','2027-01-05'],
                            'brent':[89,90,91,92,95],'wti':[79,80,81,82,85]})
        d=tuesday_brent_prices(frame)
        self.assertEqual(d.date.dt.strftime('%Y-%m-%d').tolist(),['2026-12-15','2026-12-22','2027-01-05'])
        self.assertEqual(d.target_brent_ww_fwd_1.iloc[0],2)
        self.assertTrue(pd.isna(d.target_brent_ww_fwd_1.iloc[1]))
        self.assertTrue(pd.isna(d.y_brent_ww.iloc[2]))

    def test_cot_schedule_change(self):
        d=weekly_wti_positions(pd.DataFrame({'date':['2026-12-14','2026-12-16','2026-12-21','2026-12-28'],
            'WTI_CME_mm_net':[-7,-1,10,-.853]}))
        self.assertEqual(d.date.dt.strftime('%Y-%m-%d').tolist(),['2026-12-15','2026-12-22','2026-12-29'])
        self.assertEqual(d.WTI_CME_mm_net.tolist(),[-7,10,-.853])

    def test_primary_history_and_average(self):
        html='<table><tr><td>2026-Dec</td><td>12/25</td><td>24.7</td></tr></table>'
        hist=parse_history(html,'days')
        self.assertEqual(hist.iloc[0],24.7)
        idx=pd.to_datetime(['2021-12-31','2022-12-30','2023-12-29','2024-12-27','2025-12-26','2026-12-25'])
        data={name:pd.Series([20,21,22,23,24,25],index=idx,name=name) for name in SERIES}
        d=make_days_supply(data)
        self.assertEqual(d.iloc[-1].crude_US_days_5yr_avg,22)
        self.assertEqual(d.iloc[-1].crude_US_days_vs_avg,3)
        self.assertTrue(pd.isna(d.iloc[0].crude_US_days_5yr_avg))

    def test_incomplete_days_supply_snapshot(self):
        code=list(SERIES)
        data={name:pd.Series([25],index=pd.to_datetime(['2026-12-25']),name=name) for name in code}
        data[code[-1]]=pd.Series([25],index=pd.to_datetime(['2026-12-18']),name=code[-1])
        with self.assertRaisesRegex(ValueError,'different terminal weeks'):
            make_days_supply(data)

if __name__=='__main__':
    unittest.main()
