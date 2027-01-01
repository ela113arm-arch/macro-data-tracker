import unittest
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch
from transport_fuel_sources.us_canada import _eia_monthly_history
from transport_fuel_sources.europe import _spain_downloads
from transport_fuel_sources.other import _mexico_rows


class TransportPullTests(unittest.TestCase):
    def test_exact_eia_monthly_history_parsing(self):
        markup = "<table><tr><td>2026</td>" + "".join(f"<td>{v}</td>" for v in
            ['8,258','8,586','8,853','9,123','8,682','8,917','8,946','8,980','8,900','8,716','','']) + "</tr></table>"
        rows = _eia_monthly_history(markup)
        self.assertEqual(rows['2026-10-01'],8716)
        self.assertNotIn('2026-11-01',rows)

    def test_pemex_historical_m3_totals(self):
        periods = "Jul/2020 Ago/2020 Sep/2020 Oct/2020 Nov/2020 Dic/2020 Ene/2021 Feb/2021 Mar/2021 Abr/2021 May/2021 Jun/2021 Jul/2021 Ago/2021".split()
        markup = "<table><tr><td>Descripción</td><td>m3</td>" + "".join(f"<td>{v}</td>" for v in periods) + "</tr>"
        for name, value in (("Gasolinas","2,748,739.846"),("Turbosina","144,941.829"),("Diesel","1,028,646.549")):
            markup += f"<tr><td>{name}</td><td></td>" + f"<td>{value}</td>" * 13 + "<td>N/D</td></tr>"
        rows = _mexico_rows(markup+"</table>")
        self.assertEqual(len(rows),13)
        self.assertEqual(rows[0]["date"],"2020-07-01")
        self.assertEqual(rows[0]["diesel"],1028646.549)

    def test_spain_january_does_not_require_unpublished_year(self):
        calls=[]
        def get(session,url):
            calls.append(url)
            if url.endswith('.xls'):
                return SimpleNamespace(content=b'\xd0\xcf\x11\xe0')
            return SimpleNamespace(text='')
        with patch('transport_fuel_sources.europe._get',side_effect=get):
            resolved=_spain_downloads(None,date(2027,1,1))
        self.assertEqual(set(resolved),set(range(2020,2027)))
        self.assertFalse(any('consumption-2027' in url for url in calls))


if __name__=='__main__':
    unittest.main()
