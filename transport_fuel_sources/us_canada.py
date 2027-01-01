"""EIA United States and Statistics Canada transport-fuel adapters."""

from datetime import datetime, timezone
import io
import re
import zipfile

import pandas as pd

from . import PRODUCTS, START, iso_month, parse_number, validate_rows

EIA_URL = "https://www.eia.gov/dnav/pet/xls/PET_CONS_PSUP_DC_NUS_MBBLPD_M.xls"
CANADA_URL = "https://www150.statcan.gc.ca/n1/tbl/csv/25100081-eng.zip"


def _eia_series_columns(raw):
    """Resolve documented EIA source-key variants without fuzzy matching."""
    keys = [(str(v).strip().upper(), i) for i, v in enumerate(raw.iloc[1]) if pd.notna(v)]
    needed = {"gasoline": "MGFUPUS2", "jet_fuel": "MKJUPUS2", "diesel": "MDIUPUS2"}
    found = {}
    for product, central in needed.items():
        matches = [
            (key, index) for key, index in keys
            if key in {central, f"PET.{central}", f"{central}.M", f"PET.{central}.M"}
        ]
        if len(matches) != 1:
            raise ValueError(f"EIA workbook requires one exact {central} source key; found {len(matches)}")
        found[product] = matches[0][1]
    return found


def _response(session, url):
    response = session.get(url, timeout=90)
    response.raise_for_status()
    return response


EIA_MONTHLY_KEYS = {"gasoline":"MGFUPUS2", "jet_fuel":"MKJUPUS2", "diesel":"MDIUPUS2"}
EIA_HISTORY_URLS = {
    product:f"https://www.eia.gov/dnav/pet/hist/LeafHandler.ashx?f=M&n=PET&s={key}"
    for product,key in EIA_MONTHLY_KEYS.items()
}
EIA_BULK_URL = "https://www.eia.gov/opendata/bulk/PET.zip"


def _eia_monthly_history(text):
    from bs4 import BeautifulSoup
    values = {}
    for tr in BeautifulSoup(text, "html.parser").find_all("tr"):
        cells = [td.get_text(" ", strip=True) for td in tr.find_all("td", recursive=False)]
        if len(cells) != 13 or not re.fullmatch(r"\d{4}", cells[0]):
            continue
        year = int(cells[0])
        for month, raw in enumerate(cells[1:], 1):
            period = f"{year:04d}-{month:02d}-01"
            if period < START or not raw:
                continue
            value = parse_number(raw)
            if value is not None:
                if period in values and values[period] != value:
                    raise ValueError(f"Conflicting EIA monthly row {period}")
                values[period] = value
    if not values:
        raise ValueError("No official EIA monthly history")
    return values


def _fetch_eia_histories(session, today=None):
    by_product = {}
    for product,url in EIA_HISTORY_URLS.items():
        try:
            by_product[product] = _eia_monthly_history(_response(session,url).text)
        except Exception as exc:
            code = getattr(getattr(exc, "response", None), "status_code", None)
            reason = f"HTTP {code}" if code is not None else type(exc).__name__
            raise ValueError(f"{product} history unavailable: {reason}") from exc
    rows = _shared_eia_rows(by_product)
    latest = rows[-1]["date"][:7]
    return {
        "rows":rows, "native_unit":"thousand b/d", "source_urls":list(EIA_HISTORY_URLS.values()),
        "vintage":f"EIA published monthly histories retrieved {datetime.now(timezone.utc).date().isoformat()}; data through {latest}.",
        "validation_note":f"Exact MGFUPUS2/MKJUPUS2/MDIUPUS2 histories in thousand b/d, complete shared periods; final row {latest}.",
    }


def _shared_eia_rows(by_product):
    dates = set.union(*(set(values) for values in by_product.values()))
    if not dates or any(dates != set(values) for values in by_product.values()):
        coverage = ", ".join(f"{p}: {max(v,default='none')} ({len(v)} rows)" for p,v in by_product.items())
        raise ValueError(f"Incomplete gasoline/jet/distillate coverage: {coverage}")
    return validate_rows([
        {"date":period, **{product:values[period] for product,values in by_product.items()}}
        for period in sorted(dates)
    ], "thousand b/d")


def _fetch_eia_bulk(session, today=None):
    from eia_safe import bulk_rows
    by_product = {
        product:{row["period"]+"-01":row["value"] for row in bulk_rows(
            "PET",key,"monthly","Thousand Barrels per Day") if row["period"] >= START[:7]}
        for product,key in EIA_MONTHLY_KEYS.items()
    }
    rows = _shared_eia_rows(by_product)
    return {"rows":rows,"native_unit":"thousand b/d",
            "source_urls":[EIA_BULK_URL],
            "vintage":f"EIA public PET bulk retrieved {datetime.now(timezone.utc).date().isoformat()}; data through {rows[-1]['date'][:7]}.",
            "validation_note":"Exact MGFUPUS2/MKJUPUS2/MDIUPUS2 monthly IDs; complete shared periods and units."}


def fetch_united_states(session, today=None, minimum_month=None):
    # A valid but older extract must not prevent a fresher official fallback.
    attempts = []
    for name, fetch, urls in (("published_histories", _fetch_eia_histories, list(EIA_HISTORY_URLS.values())),
                              ("product_supplied_workbook", _fetch_eia_workbook, [EIA_URL]),
                              ("public_bulk_archive", _fetch_eia_bulk, [EIA_BULK_URL])):
        attempt = {"source":name, "source_urls":urls}
        attempts.append(attempt)
        try:
            result = fetch(session, today)
            rows = result["rows"]
            latest = rows[-1]["date"]
            attempt.update(latest_month=latest, row_count=len(rows), source_urls=result["source_urls"])
            if minimum_month and latest < minimum_month:
                attempt.update(status="older", error=f"Older than accepted {minimum_month}")
                continue
            attempt["status"] = "ok"
            return {**result, "source_attempts":attempts}
        except Exception as exc:
            # These public endpoints contain no credentials. Preserve HTTP
            # status without including arbitrary request URLs or headers.
            response = getattr(exc, "response", None)
            code = getattr(response, "status_code", None)
            error = f"HTTP {code}" if code is not None else (
                str(exc)[:250] if isinstance(exc, ValueError) else type(exc).__name__)
            attempt.update(status="error", error=error)
    exc = ValueError("No complete US source covers the accepted monthly history")
    exc.source_attempts = attempts
    raise exc


def _fetch_eia_workbook(session, today=None):
    response = _response(session, EIA_URL)
    workbook = pd.ExcelFile(io.BytesIO(response.content))
    raw = pd.read_excel(workbook, sheet_name="Data 1", header=None)
    columns = _eia_series_columns(raw)
    rows = []
    # Row 2 is the human-readable header; observations start below it.
    for _, record in raw.iloc[3:].iterrows():
        if pd.isna(record.iloc[0]) or str(record.iloc[0]).strip().lower() in {"nat", "nan"}:
            continue
        period = iso_month(record.iloc[0])
        # The EIA workbook starts in 1936, while the dashboard contract starts
        # in July 2020. Older rows may legitimately have missing series values.
        if period < START:
            continue
        values = {product: parse_number(record.iloc[index]) for product, index in columns.items()}
        if all(value is None for value in values.values()):
            continue
        if any(value is None for value in values.values()):
            raise ValueError(f"EIA row {period} has an incomplete product set")
        rows.append({"date": period, **values})
    rows = validate_rows(rows, "thousand b/d")
    latest = rows[-1]["date"][:7]
    return {
        "rows": rows,
        "native_unit": "thousand b/d",
        "source_urls": [EIA_URL],
        "vintage": f"EIA Product Supplied workbook retrieved {datetime.now(timezone.utc).date().isoformat()}; data through {latest}.",
        "validation_note": f"Data 1 source keys MGFUPUS2, MKJUPUS2 and MDIUPUS2; final row {latest} checked after workbook parsing.",
    }


def fetch_canada(session, today=None):
    response = _response(session, CANADA_URL)
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        names = [name for name in archive.namelist() if name.endswith(".csv") and "MetaData" not in name]
        if not names:
            raise ValueError("Statistics Canada download does not contain the data CSV")
        raw = pd.read_csv(archive.open(names[0]))
    required = {"REF_DATE", "GEO", "Supply and disposition", "Products", "VALUE", "UOM", "SCALAR_FACTOR"}
    if not required.issubset(raw.columns):
        raise ValueError(f"Statistics Canada CSV missing columns: {sorted(required - set(raw.columns))}")
    products = {
        "Finished motor gasoline": "gasoline",
        "Kerosene-type jet fuel": "jet_fuel",
        "Distillate fuel oil": "diesel",
    }
    subset = raw[
        (raw["GEO"] == "Canada")
        & (raw["Supply and disposition"] == "Products supplied, disposition")
        & raw["Products"].isin(products)
    ].copy()
    if set(subset["UOM"].dropna()) != {"Cubic metres"}:
        raise ValueError("Statistics Canada unit changed; expected Cubic metres")
    if set(subset["SCALAR_FACTOR"].dropna()) != {"units"}:
        raise ValueError("Statistics Canada scalar factor changed; expected units")
    if "STATUS" in subset:
        # A status flag with no value means the publisher suppressed the
        # observation. It must not be converted to zero or carried forward.
        subset = subset[subset["VALUE"].notna()].copy()
    subset["product"] = subset["Products"].map(products)
    subset["date"] = subset["REF_DATE"].map(iso_month)
    if subset.duplicated(["date", "product"]).any():
        raise ValueError("Statistics Canada extract has duplicate country/product/month rows")
    pivot = subset.pivot(index="date", columns="product", values="VALUE").reset_index()
    rows = []
    for record in pivot.to_dict("records"):
        rows.append({"date": record["date"], **{product: record.get(product) for product in PRODUCTS}})
    rows = [row for row in rows if row["date"] >= START]
    rows = validate_rows(rows, "m3")
    latest = rows[-1]["date"][:7]
    return {
        "rows": rows,
        "native_unit": "m3",
        "source_urls": [CANADA_URL],
        "vintage": f"Statistics Canada table 25-10-0081-01 retrieved {datetime.now(timezone.utc).date().isoformat()}; data through {latest}.",
        "validation_note": f"Canada / Products supplied, disposition / three mapped products; final row {latest} checked after CSV pivot.",
    }



