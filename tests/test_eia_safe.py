import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import pandas as pd
import eia_safe as e

class DataSafetyTests(unittest.TestCase):
    def setUp(self):
        e._api_blocked = False

    def test_failed_second_page_discards_partial_and_uses_exact_bulk(self):
        class Ok:
            def raise_for_status(self): pass
            def json(self): return {'response':{'data':[{'period':'2026-12-18','value':1}]}}
        def getter(url,params,timeout):
            if params['offset']: raise TimeoutError()
            return Ok()
        official=[{'period':'2026-12-25','value':428269}]
        with patch.object(e,'bulk_rows',return_value=official):
            result=e.series_rows('https://api.eia.gov/v2/petroleum/stoc/wstk/data/',{
                'api_key':'fake','frequency':'weekly','length':1,
                'sort[0][direction]':'asc'},key='WCESTUS1',units='Thousand Barrels',getter=getter)
        self.assertEqual(result,official)

    def test_no_zero_fill_or_loss_of_existing_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'x.csv'
            pd.DataFrame({'date':['2026-12-11','2026-12-18'],'crude':[422,423],'gas':[226,227]}).to_csv(path,index=False)
            new=pd.DataFrame({'date':['2026-12-18','2026-12-25'],'crude':[None,428],'gas':[0,None]})
            result=e.preserve_history(new,path,['date']).sort_values('date')
            self.assertEqual(len(result),3)
            self.assertEqual(result.iloc[1]['crude'],423)
            self.assertEqual(result.iloc[1]['gas'],0)
            self.assertTrue(pd.isna(result.iloc[2]['gas']))

    def test_monthly_lagging_bulk_does_not_revert_revisions(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'psm.csv'
            pd.DataFrame({'date':['2026-09-01','2026-10-01'],
                          'production':[13929,13641],'adjustment':[-142,-321]}).to_csv(path,index=False)
            stale=pd.DataFrame({'date':['2026-09-01','2026-10-01'],
                                'production':[13991,None],'adjustment':[-143,-320]})
            result=e.preserve_history(stale,path,['date'],keep_latest_monthly_vintage=True).sort_values('date')
            self.assertEqual(result.production.tolist(),[13929,13641])
            self.assertEqual(result.adjustment.tolist(),[-143,-320])
            fresh=pd.DataFrame({'date':['2026-09-01','2026-10-01'],
                                'production':[13930,13642]})
            result=e.preserve_history(fresh,path,['date'],keep_latest_monthly_vintage=True).sort_values('date')
            self.assertEqual(result.production.tolist(),[13930,13642])

    def test_duplicate_keys_fail_before_publish(self):
        new=pd.DataFrame({'date':['2026-12-25']*2,'x':[1,2]})
        with self.assertRaises(ValueError):
            e.combine_history(new,pd.DataFrame(),['date'])

    def test_suppression_and_unit_validation(self):
        item={'units':'Thousand Barrels','data':[['20261225',428269],['20261218',None],['20261211',0]]}
        with patch.object(e,'_archive',return_value={'PET.WCESTUS1.W':item}):
            rows=e.bulk_rows('PET','WCESTUS1','weekly','Thousand Barrels')
            self.assertEqual([x['value'] for x in rows],[0,428269])
            self.assertEqual(e.bulk_rows('PET','WCESTUS1','weekly','Thousand Barrels per Day'),[])
        self.assertIsNone(e.inventory_key('EPLLPZ','R40'))

    def test_us_transport_fallback_ignores_pre_dashboard_months_and_requires_complete_dates(self):
        from transport_fuel_sources.us_canada import fetch_united_states
        class Fail:
            def get(self,*args,**kwargs): raise TimeoutError()
        periods=['1999-01']+[str(p) for p in pd.period_range('2020-07','2021-07',freq='M')]
        rows=[{'period':p,'value':100} for p in periods]
        with patch.object(e,'bulk_rows',return_value=rows):
            result=fetch_united_states(Fail())
        self.assertEqual(len(result['rows']),13)
        self.assertEqual(result['rows'][0]['date'],'2020-07-01')
        with patch.object(e,'bulk_rows',side_effect=lambda group,key,freq,units:rows[:-1] if key=='MDIUPUS2' else rows):
            with self.assertRaises(ValueError): fetch_united_states(Fail())

    def test_duc_and_cot_require_all_legs(self):
        cols=['a','b','c','d','e','f']
        q=pd.DataFrame([[1,2,3,4,5,None],[1,2,3,4,5,6]],columns=cols)
        result=e.coherent_duc(q,cols)
        self.assertTrue(pd.isna(result.iloc[0].duc_wells))
        self.assertEqual(result.iloc[1].duc_wells,21)
        cot=pd.DataFrame({'date':pd.to_datetime(['2026-11-03','2026-11-10','2026-11-24']),
                          'WTI_CME_mm_net':[1,2,3],'BRENT_ICE_mm_net':[4,None,6]})
        p=e.paired_cot(cot)
        self.assertEqual(p.iloc[0].COMBINED_mm_net,5)
        self.assertTrue(pd.isna(p.iloc[1].COMBINED_mm_net))
        self.assertTrue(pd.isna(p.iloc[2].COMBINED_mm_net_ww))

if __name__=='__main__':unittest.main()
