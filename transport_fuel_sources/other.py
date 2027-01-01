"""Official Brazil, Mexico and Australia transport-fuel adapters.

Brazil has a stable open CSV; Mexico uses PEMEX's public monthly table query.
Australia retains last good data until its official workbook is verified.
"""
from datetime import date, datetime, timezone
import io
import re
import unicodedata
import pandas as pd
from . import START, PRODUCTS, iso_month, parse_number, validate_rows

ANP_LANDING = 'https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos'
ANP_URLS = [
 'https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/vdpb/vendas-derivados-petroleo-e-etanol/vendas-combustiveis-m3-1990-2026.csv',
 'https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/vdpb/vendas-derivados-petroleo-e-etanol/vendas-combustiveis-m3-1990-2025.csv',
]

def _get(session,url):
 r=session.get(url,timeout=(10,90));r.raise_for_status()
 if not r.content: raise ValueError('Empty official response')
 return r

def _norm(v):
 return ''.join(c for c in unicodedata.normalize('NFKD',str(v or '')) if not unicodedata.combining(c)).upper().strip()

def fetch_brazil(session,today=None):
 response=None;url=None
 for candidate in ANP_URLS:
  try: response=_get(session,candidate);url=candidate;break
  except Exception: continue
 if response is None: raise ValueError('ANP fuel-sales CSV unavailable at current or prior official endpoint')
 raw=pd.read_csv(io.BytesIO(response.content),sep=';',decimal=',',encoding='utf-8-sig')
 expected={'ANO','MÊS','GRANDE REGIÃO','UNIDADE DA FEDERAÇÃO','PRODUTO','VENDAS'}
 if not expected.issubset(raw.columns): raise ValueError(f'ANP CSV missing columns: {sorted(expected-set(raw.columns))}')
 products={_norm('GASOLINA C'):'gasoline',_norm('QUEROSENE DE AVIAÇÃO'):'jet_fuel',_norm('ÓLEO DIESEL'):'diesel'}
 raw['product_key']=raw['PRODUTO'].map(_norm).map(products)
 raw=raw[raw['product_key'].notna()].copy()
 states=set(raw['UNIDADE DA FEDERAÇÃO'].dropna().map(_norm))
 if len(states)<20: raise ValueError(f'ANP expected 27 federative units; found {len(states)}')
 months={'JAN':1,'FEV':2,'MAR':3,'ABR':4,'MAI':5,'JUN':6,'JUL':7,'AGO':8,'SET':9,'OUT':10,'NOV':11,'DEZ':12}
 raw['month_num']=raw['MÊS'].map(lambda x:months.get(_norm(x)))
 if raw['month_num'].isna().any(): raise ValueError('ANP month labels changed')
 raw['date']=raw.apply(lambda r:f"{int(r['ANO']):04d}-{int(r['month_num']):02d}-01",axis=1)
 raw['value']=raw['VENDAS'].map(parse_number)
 if raw['value'].isna().any() or (raw['value']<0).any(): raise ValueError('ANP contains invalid sales values')
 # The file is state-level. Aggregate only the 27 federative units, never
 # regional/national subtotal rows that may appear in future releases.
 valid_states={_norm(x) for x in ('ACRE','ALAGOAS','AMAPÁ','AMAZONAS','BAHIA','CEARÁ','DISTRITO FEDERAL','ESPÍRITO SANTO','GOIÁS','MARANHÃO','MATO GROSSO','MATO GROSSO DO SUL','MINAS GERAIS','PARÁ','PARAÍBA','PARANÁ','PERNAMBUCO','PIAUÍ','RIO DE JANEIRO','RIO GRANDE DO NORTE','RIO GRANDE DO SUL','RONDÔNIA','RORAIMA','SANTA CATARINA','SÃO PAULO','SERGIPE','TOCANTINS')}
 raw=raw[raw['UNIDADE DA FEDERAÇÃO'].map(_norm).isin(valid_states)]
 grouped=raw.groupby(['date','product_key'],as_index=False)['value'].sum()
 pivot=grouped.pivot(index='date',columns='product_key',values='value').reset_index()
 rows=[{'date':r['date'],**{p:r.get(p) for p in PRODUCTS}} for r in pivot.to_dict('records')]
 rows=[r for r in rows if r['date']>=START]
 rows=validate_rows(rows,'m3')
 latest=rows[-1]['date'][:7]
 return {'rows':rows,'native_unit':'m3','source_urls':[url,ANP_LANDING], 'vintage':f'ANP fuel-sales CSV retrieved {datetime.now(timezone.utc).date().isoformat()}; data through {latest}.','validation_note':f'ANP state-level CSV aggregated once across 27 federative units for GASOLINA C, QUEROSENE DE AVIAÇÃO and ÓLEO DIESEL. Final native row {latest}: {rows[-1]["gasoline"]}, {rows[-1]["jet_fuel"]}, {rows[-1]["diesel"]} m3.'}

PEMEX_URL = "https://ebdi.pemex.com/bdi/bdiController.do?action=cuadro&cvecua=RVOLVIN"


def _mexico_rows(content):
    from bs4 import BeautifulSoup
    months = {m:i for i,m in enumerate(("Ene","Feb","Mar","Abr","May","Jun","Jul","Ago","Sep","Oct","Nov","Dic"),1)}
    wanted = {"Gasolinas":"gasoline","Turbosina":"jet_fuel","Diesel":"diesel"}
    headers = None
    products = {}
    for tr in BeautifulSoup(content,"html.parser").find_all("tr"):
        cells = [td.get_text(" ",strip=True) for td in tr.find_all(["td","th"],recursive=False)]
        if len(cells)<3:
            continue
        if cells[0]=="Descripción" and cells[1]=="m3" and all(re.fullmatch(r"[A-Z][a-z]{2}/20\d{2}", c) for c in cells[2:]):
            headers = [f"{int(y):04d}-{months[m]:02d}-01" for m,y in (c.split("/") for c in cells[2:])]
        if cells[0] in wanted:
            if cells[0] in products:
                raise ValueError("Duplicate PEMEX national total row")
            products[cells[0]] = cells[2:]
    if headers is None or set(products)!=set(wanted) or any(len(v)!=len(headers) for v in products.values()):
        raise ValueError("PEMEX RVOLVIN missing exact m3 monthly header or product rows")
    rows=[]
    for i,period in enumerate(headers):
        values={wanted[label]:None if raw[i] in ("N/D","") else parse_number(raw[i]) for label,raw in products.items()}
        if all(value is None for value in values.values()):
            continue
        if any(value is None for value in values.values()):
            raise ValueError(f"PEMEX incomplete month {period}")
        rows.append({"date":period,**values})
    return validate_rows(rows,"m3")


def fetch_mexico(session,today=None):
    from bs4 import BeautifulSoup
    from urllib.parse import urljoin
    response=_get(session,PEMEX_URL)
    form=BeautifulSoup(response.content,"html.parser").find("form",attrs={"name":"optionsForm"})
    if not form or "subAction=applyOptions" not in form.get("action",""):
        raise ValueError("PEMEX historical query form changed")
    fields={}
    for element in form.find_all(["input","select"]):
        name=element.get("name")
        if not name or element.has_attr("disabled"):
            continue
        if element.name=="select":
            selected=element.find("option",selected=True)
            if selected:
                fields[name]=selected.get("value")
        elif element.get("type")=="hidden" or (element.get("type")=="radio" and element.has_attr("checked")):
            fields[name]=element.get("value","")
    # These end fields are the source's latest displayed month; N/D months
    # are never promoted to zeros by the parser.
    end_month,end_year=fields["mesfin"],fields["anofin"]
    span=f"07/2020-{end_month}/{end_year}"
    fields.update(mesini="07",anoini="2020",periodicidad="1",
                  lineaParametros=f"MENSUAL,{span},REALES",
                  lineaParametrosLabel=f"MENSUAL,{span},OBSERVADO",nParam="0")
    action=urljoin(PEMEX_URL,form["action"])
    result=session.post(action,data=fields,timeout=45)
    result.raise_for_status()
    rows=_mexico_rows(result.content)
    latest=rows[-1]["date"]
    return {"rows":rows,"native_unit":"m3","source_urls":[PEMEX_URL,action],
            "vintage":f"PEMEX institutional monthly RVOLVIN table retrieved {datetime.now(timezone.utc).date().isoformat()}; data through {latest[:7]}.",
            "validation_note":f"Exact m3 national Gasolinas, Turbosina, Diesel total rows; N/D excluded; final row {latest[:7]}."}


def fetch_australia(session,today=None):
 raise RuntimeError('Australian Petroleum Statistics official workbook parser still requires live attachment verification')

