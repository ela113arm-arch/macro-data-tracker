"""Official EIA WPSR days of supply (four-week average demand), not a one-week proxy."""
from datetime import datetime
import re

import pandas as pd
import requests
from bs4 import BeautifulSoup

SERIES = {
    'crude_US_days': 'W_EPC0_VSD_NUS_DAYS',
    'gasoline_US_days': 'W_EPM0_VSD_NUS_DAYS',
    'distillate_US_days': 'W_EPD0_VSD_NUS_DAYS',
}


def parse_history(html, name):
    soup = BeautifulSoup(html, 'html.parser')
    rows = {}
    for tr in soup.find_all('tr'):
        cells = [td.get_text(' ', strip=True) for td in tr.find_all('td', recursive=False)]
        if len(cells) < 3 or not re.fullmatch(r'\d{4}-[A-Za-z]{3}', cells[0]):
            continue
        month = datetime.strptime(cells[0], '%Y-%b')
        for date, value in zip(cells[1::2], cells[2::2]):
            value = value.replace(',', '')
            if not re.fullmatch(r'\d{2}/\d{2}', date) or not re.fullmatch(r'\d+(?:\.\d+)?', value):
                continue
            day = datetime.strptime(f'{month.year}/{date}', '%Y/%m/%d')
            if day.month != month.month or day.weekday() != 4 or float(value) <= 0:
                raise ValueError(f'Invalid {name} observation {day}: {value}')
            if day in rows and rows[day] != float(value):
                raise ValueError(f'Conflicting {name} observation {day}')
            rows[day] = float(value)
    if not rows:
        raise ValueError(f'No EIA history for {name}')
    return pd.Series(rows, name=name).sort_index()


def make_days_supply(histories, min_date='2017-01-01'):
    if set(histories) != set(SERIES):
        raise ValueError('Incomplete official days-of-supply series')
    full = pd.concat(histories.values(), axis=1).sort_index()
    latest = full.index.max()
    if not full.loc[latest, list(SERIES)].notna().all():
        raise ValueError('Days-of-supply series have different terminal weeks')
    iso = full.index.isocalendar()
    full['week'] = iso.week.to_numpy()
    full['year'] = iso.year.to_numpy()
    # Each row's comparison is the same ISO week in five previous completed
    # years; require all five observations (rare week 53 remains missing).
    for name in SERIES:
        previous = full.set_index(['year', 'week'])[name]
        averages = []
        for year, week in zip(full.year, full.week):
            values = [previous.get((year-i,week), float('nan')) for i in range(1,6)]
            averages.append(sum(values)/5 if all(pd.notna(v) for v in values) else float('nan'))
        full[name+'_5yr_avg'] = averages
        full[name+'_vs_avg'] = full[name] - full[name+'_5yr_avg']
    full = full[full.index >= pd.Timestamp(min_date)].copy()
    full.index.name = 'date'
    return full.reset_index()


def fetch_official_days_supply():
    histories = {}
    for name, code in SERIES.items():
        url = f'https://www.eia.gov/dnav/pet/hist/LeafHandler.ashx?n=PET&s={code}&f=W'
        response = requests.get(url, timeout=45)
        response.raise_for_status()
        histories[name] = parse_history(response.text, name)
    return make_days_supply(histories)
