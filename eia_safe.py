"""Small authenticated EIA reader with official bulk fallback and safe CSV publishing.

Bulk series are matched by exact ID, frequency and units. Published observation
dates, not download dates, determine coverage. Missing observations never become zero.
"""
import datetime as dt
import json
import math
import os
import tempfile
import threading
import urllib.request
import zipfile
from pathlib import Path

import pandas as pd

STOCK_PRODUCTS = {'EPC0':'WCEST', 'EPM0':'WGTST', 'EPD0':'WDIST',
                  'EPJK':'WKJST', 'EPPR':'WREST', 'EPLLPZ':'WPRST'}
AREAS = {'NUS':'US1','R10':'P11','R20':'P21','R30':'P31','R40':'P41','R50':'P51'}
def inventory_key(product, region):
    if product == 'EPL0XP' and region == 'NUS':
        return 'W_EPL0XP_SAE_NUS_MBBL'
    if product == 'EPLLPZ' and region in ('R40','R50'):
        return None  # EIA reports PADD 4+5 together; don't split.
    return STOCK_PRODUCTS[product] + AREAS[region] if product in STOCK_PRODUCTS and region in AREAS else None

# Exact same product and process as the PSM facet request. No proxy for EPM0
# or propane series whose scope is not established.
PSM_KEYS = {
    ('EPC0','FPF'):'MCRFPUS2', ('EPC0','IM0'):'MCRIMUS2',
    ('EPC0','EEX'):'MCREXUS2', ('EPC0','YIR'):'MCRRIUS2', ('EPC0','SCG'):'MCRSCUS2',
    ('EPD0','YPR'):'MDIRPUS2', ('EPD0','IM0'):'MDIIMUS2',
    ('EPD0','EEX'):'MDIEXUS2', ('EPD0','VPP'):'MDIUPUS2', ('EPD0','SCG'):'MDISCUS2',
    ('EPJK','YPR'):'MKJRPUS2', ('EPJK','IM0'):'MKJIMUS2',
    ('EPJK','EEX'):'MKJEXUS2', ('EPJK','VPP'):'MKJUPUS2', ('EPJK','SCG'):'MKJSCUS2',
}
WEEKLY_KEYS = {
 'WCRFPUS2','WCRIMUS2','WCREXUS2','WCRRIUS2','WCRRIP12','WCRRIP22','WCRRIP32',
 'WCRRIP42','WCRRIP52','WGFRPUS2','WGTIMUS2','WGFUPUS2','WDIRPUS2','WDIIMUS2',
 'WDIEXUS2','WDIUPUS2','WKJRPUS2','WKJIMUS2','WKJEXUS2','WKJUPUS2',
 'WCSSTUS1','WTESTUS1',
}
DUC_KEYS = {'DUCSHA','DUCSPM','DUCSEF','DUCSAP','DUCSBK','DUCSR48'}
_inventory = {inventory_key(p,a) for p in (*STOCK_PRODUCTS,'EPL0XP') for a in AREAS} - {None}
ALLOW = {
 'PET': {f'PET.{s}.W' for s in WEEKLY_KEYS | _inventory} |
        {f'PET.{s}.M' for s in set(PSM_KEYS.values()) | {'MCRUA_NUS_2','MGFUPUS2'}},
 'STEO': {f'STEO.{s}.M' for s in DUC_KEYS},
 'NG': {'NG.NW2_EPG0_SWO_R48_BCF.W'},
}
_bulk_cache = {}
_bulk_lock = threading.Lock()
_api_blocked = False
_source_status = {}

def _archive(group):
    # Single bounded archive retrieval per job, shared across concurrent fetchers.
    with _bulk_lock:
        if group in _bulk_cache:
            return _bulk_cache[group]
        result = {}
        try:
            with tempfile.TemporaryFile() as file:
                url = f'https://www.eia.gov/opendata/bulk/{group}.zip'
                override = os.environ.get('EIA_BULK_FIXTURE_DIR')
                source = open(Path(override)/f'{group}.zip','rb') if override else urllib.request.urlopen(url,timeout=40)
                with source as r:
                    size = 0
                    while chunk := r.read(1024*1024):
                        size += len(chunk)
                        if size > 90*1024*1024:
                            raise ValueError('bulk archive exceeds limit')
                        file.write(chunk)
                file.seek(0)
                with zipfile.ZipFile(file) as z, z.open(f'{group}.txt') as rows:
                    if z.getinfo(f'{group}.txt').file_size > 900*1024*1024:
                        raise ValueError('bulk member exceeds limit')
                    for line in rows:
                        if b'"series_id"' not in line:
                            continue
                        item = json.loads(line)
                        key = item.get('series_id')
                        if key in ALLOW[group]:
                            if key in result:
                                raise ValueError('duplicate bulk series')
                            result[key] = item
            print(f'  EIA public {group} bulk: {len(result)} exact series')
        except Exception as exc:
            print(f'  EIA public {group} bulk unavailable ({type(exc).__name__})')
            result = {}
        _bulk_cache[group] = result
        return result

def _period(raw, frequency):
    value = str(raw)
    if frequency == 'weekly':
        return dt.datetime.strptime(value, '%Y%m%d' if len(value)==8 else '%Y-%m-%d').date().isoformat()
    return dt.datetime.strptime(value, '%Y%m' if len(value)==6 else '%Y-%m').strftime('%Y-%m')

def bulk_rows(group, key, frequency, units):
    if not key:
        return []
    ident = f'{group}.{key}.{"W" if frequency=="weekly" else "M"}'
    if ident not in ALLOW[group]:
        return []
    item = _archive(group).get(ident)
    if not item:
        return []
    # STEO DUC series omit units in the official bulk file. IDs and names
    # identify well counts; use only historical periods.
    if group == 'STEO':
        if 'Drilled but Uncompleted Wells' not in item.get('name',''):
            return []
    elif str(item.get('units','')).casefold() != units.casefold():
        print(f'  EIA bulk {key}: unit mismatch')
        return []
    output = {}
    for raw,value in item.get('data',[]):
        if not isinstance(value,(int,float)) or not math.isfinite(value):
            continue
        period = _period(raw,frequency)
        if period > dt.date.today().isoformat()[:len(period)]:
            continue
        if group == 'STEO' and str(raw) > item.get('lastHistoricalPeriod',''):
            continue
        if period in output:
            raise ValueError(f'duplicate period for {key}')
        output[period] = {'period':period,'value':value}
    if group=='STEO':
        _source_status[f'{group}.{key}.{frequency}']={'source':'public_bulk' if output else 'unavailable','latest':max(output,default=None)}
    return [output[p] for p in sorted(output)]

def series_rows(url, params, *, group='PET', key=None, units='Thousand Barrels per Day', getter=None):
    """Return exact API rows or documented keyless bulk observations, never partial pages."""
    global _api_blocked
    frequency=params['frequency']
    rows=[]
    if params.get('api_key') and not _api_blocked:
        try:
            if getter is None:
                import requests
                getter=requests.get
            offset=0
            length=params.get('length',5000)
            while True:
                res=getter(url,params={**params,'offset':offset},timeout=20)
                res.raise_for_status()
                response=res.json()['response']
                batch=response['data']
                if not isinstance(batch,list):
                    raise ValueError('invalid EIA data')
                rows.extend(batch)
                # For a requested descending window, don't download all history.
                if params.get('sort[0][direction]')=='desc' or len(batch)<length:
                    break
                offset+=length
            seen=set()
            for row in rows:
                p=row.get('period')
                v=row.get('value')
                if not p or p in seen:
                    raise ValueError('invalid/duplicate EIA period')
                seen.add(p)
                if key and row.get('series') and row['series']!=key:
                    raise ValueError('wrong EIA series')
                u=row.get('units')
                if u and group!='STEO' and str(u).casefold().replace(' ','') not in {units.casefold().replace(' ',''), {'Thousand Barrels':'mbbl','Thousand Barrels per Day':'mbbld','Billion Cubic Feet':'bcf'}.get(units,''), 'mbbl/d' if units=='Thousand Barrels per Day' else ''}:
                    raise ValueError('unit mismatch')
            valid=[]
            for row in rows:
                try:
                    value=float(row.get('value'))
                    period=_period(row['period'],frequency)
                    if not math.isfinite(value) or period>dt.date.today().isoformat()[:len(period)]:continue
                    valid.append({**row, 'period':period, 'value':value})
                except (ValueError,TypeError):
                    continue
            if valid:
                if key: _source_status[f'{group}.{key}.{frequency}']={'source':'api','latest':max(r['period'] for r in valid)}
                return valid
        except Exception as exc:
            # Never print request URLs or exception messages: they can contain api_key.
            status=getattr(getattr(exc,'response',None),'status_code',None)
            print(f'  EIA API {key or "facet"}: {type(exc).__name__} ({status or "no response"}); trying public archive')
            if status in (401,403,429,500,502,503,504) or status is None:
                _api_blocked=True
    fallback=bulk_rows(group,key,frequency,units)
    if 'start' in params:
        fallback=[r for r in fallback if r['period'] >= params['start'][:len(r['period'])]]
    if params.get('sort[0][direction]')=='desc':
        fallback=list(reversed(fallback))[:params.get('length',5000)]
    if key:
        _source_status[f'{group}.{key}.{frequency}']={'source':'public_bulk' if fallback else 'unavailable','latest':max((r['period'] for r in fallback),default=None)}
    return fallback

def write_eia_status(path):
    path=Path(path)
    contents={'checked_at_utc':dt.datetime.now(dt.timezone.utc).isoformat(),'series':dict(sorted(_source_status.items()))}
    with tempfile.NamedTemporaryFile(mode='w',dir=path.parent,delete=False) as f:
        json.dump(contents,f,indent=2)
        name=f.name
    try: os.replace(name,path)
    finally:
        if os.path.exists(name): os.unlink(name)

def read_history(path, keys):
    if not Path(path).exists(): return pd.DataFrame()
    old=pd.read_csv(path)
    for k in keys:
        if k in ('date','period'):
            old[k]=pd.to_datetime(old[k])
    if old.duplicated(keys).any():
        raise ValueError(f'{Path(path).name} has duplicate keys')
    return old

def combine_history(new, old, keys):
    """Prefer validated non-null new observations; retain missing cells and dates.
    Derived columns must be recalculated after combining."""
    new=new.copy()
    for k in keys:
        if k in ('date','period'):
            new[k]=pd.to_datetime(new[k])
    if new.duplicated(keys).any():
        raise ValueError('duplicate refresh keys')
    if old.empty: return new
    if new.empty: return old.copy()
    return new.set_index(keys).combine_first(old.set_index(keys)).reset_index()

def preserve_history(new,path,keys,*,keep_latest_monthly_vintage=False):
    old=read_history(path,keys)
    if keep_latest_monthly_vintage and not old.empty and not new.empty:
        # A lagging monthly bulk snapshot may contain superseded revisions.
        # Reject that column's older vintage until its latest date catches up.
        new=new.copy()
        new['date']=pd.to_datetime(new['date'])
        for col in set(new.columns).intersection(old.columns)-set(keys):
            latest_new=new.loc[new[col].notna(),'date'].max()
            latest_old=old.loc[old[col].notna(),'date'].max()
            if pd.notna(latest_new) and latest_new < latest_old:
                print(f'  Retaining newer monthly vintage for {col}')
                new=new.drop(columns=[col])
    return combine_history(new,old,keys)

def atomic_csv(frame,path):
    path=Path(path)
    path.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent,suffix='.tmp',delete=False) as temp:
        name=temp.name
    try:
        frame.to_csv(name,index=False)
        os.replace(name,path)
    finally:
        if os.path.exists(name): os.unlink(name)

def coherent_duc(frame, columns):
    """Only complete regional rows can form the aggregate."""
    for c in columns:
        if c not in frame: frame[c]=float('nan')
    frame=frame.copy()
    frame['duc_wells']=frame[columns].sum(axis=1,min_count=len(columns))
    return frame

def paired_cot(frame):
    frame=frame.copy()
    for c in ('WTI_CME_mm_net','BRENT_ICE_mm_net'):
        if c not in frame: frame[c]=float('nan')
    frame=frame.sort_values('date')
    frame['COMBINED_mm_net']=frame[['WTI_CME_mm_net','BRENT_ICE_mm_net']].sum(axis=1,min_count=2)
    # Difference only between consecutive paired reporting rows, never an unmatched leg.
    paired=frame['COMBINED_mm_net'].dropna()
    dates=pd.to_datetime(frame.loc[paired.index,'date'])
    frame['COMBINED_mm_net_ww']=paired.diff().where(dates.diff().dt.days.between(1,7))
    return frame
