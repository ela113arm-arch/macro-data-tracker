import unittest
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch
from transport_fuel_sources.us_canada import _eia_monthly_history
from transport_fuel_sources.europe import _spain_downloads


class TransportPullTests(unittest.TestCase):
    def test_exact_eia_monthly_history_parsing(self):
        markup = "<table><tr><td>2026</td>" + "".join(f"<td>{v}</td>" for v in
            ['8,258','8,586','8,853','9,123','8,682','8,917','8,946','8,980','8,900','8,716','','']) + "</tr></table>"
        rows = _eia_monthly_history(markup)
        self.assertEqual(rows['2026-10-01'],8716)
        self.assertNotIn('2026-11-01',rows)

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
