"""Official India, Japan, and South Korea transport-fuel adapters.

The three publishers use HTML/JSON and spreadsheet exports with layouts that
change independently.  These parsers deliberately validate the product and
unit labels before selecting a value, so an upstream layout change fails the
country refresh instead of silently changing the series.
"""

from datetime import date, datetime, timezone
import io
import re
import unicodedata
from urllib.parse import urlencode, urljoin

import pandas as pd
from bs4 import BeautifulSoup

from . import PRODUCTS, START, iso_month, parse_number, validate_rows


PPAC_PAGE = "https://ppac.gov.in/consumption/products-wise"
PPAC_DATA = "https://ppac.gov.in/AjaxController/getConsumptionPetroleumProductsData"
KNOC_URL = "https://www.petronet.co.kr/v4/excel/KDCQ0200_x.jsp"
KNOC_CODES = ("B000", "C000", "D000", "E000", "F000", "G000", "H000", "J000", "L000", "N000", "I000", "M000", "K000", "O000", "S000")


def _today(value=None):
    if value is None:
        return datetime.now(timezone.utc).date()
    return value.date() if isinstance(value, datetime) else value


def _last_completed(value=None):
    today = _today(value)
    if today.month == 1:
        return date(today.year - 1, 12, 1)
    return date(today.year, today.month - 1, 1)


def _get(session, url):
    response = session.get(url, timeout=(10, 45))
    response.raise_for_status()
    if not response.content:
        raise ValueError(f"Empty response from official source: {url}")
    return response


def _post(session, url, data):
    response = session.post(url, data=data, timeout=(10, 45), headers={"X-Requested-With": "XMLHttpRequest"})
    response.raise_for_status()
    if not response.content:
        raise ValueError(f"Empty response from official source: {url}")
    return response


def _fy(start_year):
    return f"{start_year}-{start_year + 1}"


def _india_rows(session, today=None):
    landing = _get(session, PPAC_PAGE)
    soup = BeautifulSoup(landing.content, "html.parser")
    page_id = soup.find("input", id="page_id")
    page_id = page_id.get("value") if page_id else "43"
    if page_id != "43":
        raise ValueError(f"PPAC products-wise page id changed: {page_id!r}")
    report = soup.find("select", id="getReportBy")
    if report is not None and not any((o.get("value") or "") == "1" for o in report.find_all("option")):
        raise ValueError("PPAC products-wise page does not advertise reportBy=1")

    cutoff = _last_completed(today)
    current_fy = cutoff.year if cutoff.month >= 4 else cutoff.year - 1
    rows = {}
    vintage = []
    for year in range(2020, current_fy + 1):
        response = _post(session, PPAC_DATA, {"financialYear": _fy(year), "reportBy": "1", "pageId": page_id})
        try:
            result = response.json().get("result")
        except Exception as exc:
            raise ValueError(f"PPAC {_fy(year)} response is not JSON: {exc}") from exc
        if isinstance(result, list):
            records = result
        elif isinstance(result, dict):
            records = list(result.values())
        else:
            raise ValueError(f"PPAC {_fy(year)} returned no result records")
        by_title = {}
        for record in records:
            title = str(record.get("title", "")).strip().upper()
            if title in {"MS", "ATF", "HSD"}:
                by_title[title] = record
        if set(by_title) != {"MS", "ATF", "HSD"}:
            raise ValueError(f"PPAC {_fy(year)} missing MS/ATF/HSD rows")
        modified = {str(r.get("modified_date", "")).strip() for r in by_title.values() if r.get("modified_date")}
        if modified:
            vintage.extend(sorted(modified))
        for month, name in enumerate(("april", "may", "june", "july", "august", "september", "october", "november", "december", "january", "february", "march"), 4):
            target_year = year if month <= 12 else year + 1
            if month > 12:
                month -= 12
            period = date(target_year, month, 1)
            values = {"gasoline": by_title["MS"].get(name), "jet_fuel": by_title["ATF"].get(name), "diesel": by_title["HSD"].get(name)}
            parsed = {key: parse_number(value) for key, value in values.items()}
            if period > cutoff:
                if any(value is not None for value in parsed.values()):
                    raise ValueError(f"PPAC contains a partial unpublished month {period.isoformat()}")
                continue
            if all(value is None for value in parsed.values()):
                continue
            if any(value is None for value in parsed.values()):
                raise ValueError(f"PPAC row {period.isoformat()} has an incomplete MS/ATF/HSD set")
            rows[period.isoformat()] = {"date": period.isoformat(), **parsed}
    if not rows:
        raise ValueError("PPAC returned no published monthly rows")
    # The first fiscal-year file begins in April 2020. Drop those pre-July
    # months before applying the package's July 2020 continuous-month check.
    rows = {period: row for period, row in rows.items() if period >= START}
    clean = validate_rows(rows.values(), "TMT")
    return clean, sorted(set(vintage))


def fetch_india(session, today=None):
    rows, modified = _india_rows(session, today)
    latest = rows[-1]["date"][:7]
    release = ", ".join(modified) if modified else "release date not supplied"
    return {
        "rows": rows,
        "native_unit": "TMT",
        "source_urls": [PPAC_PAGE, PPAC_DATA],
        "vintage": f"PPAC domestic consumption retrieved {_today(today).isoformat()}; source modified {release}; data through {latest}.",
        "validation_note": f"PPAC reportBy=1 pageId=43; exact titles MS, ATF, HSD and April-March fiscal columns mapped to calendar months. Final native row {latest}: {rows[-1]['gasoline']}, {rows[-1]['jet_fuel']}, {rows[-1]['diesel']} TMT.",
    }


ESTAT_JAPAN_CATALOG = "https://www.e-stat.go.jp/stat-search/files?layout=dataset&toukei=00551020"


def _japan_rows(content, today=None):
    """Parse the official product monthly table's exact domestic-sales level rows."""
    book = pd.ExcelFile(io.BytesIO(content))
    sheets = [name for name in book.sheet_names if name.startswith("需給概要（時系列表")]
    if len(sheets) != 1:
        raise ValueError("e-Stat product monthly workbook lacks the overview sheet")
    raw = pd.read_excel(book, sheet_name=sheets[0], header=None)
    labels = {
        "date": "データ年月", "category": "区分名",
        "gasoline": "ガソリン量(kl)", "jet_fuel": "ジェット燃料油量(kl)", "diesel": "軽油量(kl)",
    }
    def norm(value):
        return unicodedata.normalize("NFKC", str(value)).strip()
    cols = None
    for index, row in raw.head(15).iterrows():
        available = {norm(v): i for i, v in enumerate(row)}
        if all(label in available for label in labels.values()):
            cols = {k: available[label] for k, label in labels.items()}
            break
    if cols is None:
        raise ValueError("e-Stat product monthly overview labels/kl units changed")
    found = {}
    cutoff = _last_completed(today).isoformat()
    for _, row in raw.iloc[index + 1:].iterrows():
        if norm(row.iloc[cols["category"]]) != "国内向販売":
            continue
        month = norm(row.iloc[cols["date"]])
        if not re.fullmatch(r"20[0-9]{2}(0[1-9]|1[0-2])", month):
            raise ValueError(f"Unexpected e-Stat monthly date: {month}")
        period = f"{month[:4]}-{month[4:]}-01"
        if not START <= period <= cutoff:
            continue
        values = {product: parse_number(row.iloc[cols[product]]) for product in PRODUCTS}
        if any(v is None or v < 0 for v in values.values()) or period in found:
            raise ValueError(f"Missing, negative or duplicate e-Stat domestic sales row: {period}")
        found[period] = {"date": period, **values}
    if not found:
        raise ValueError("e-Stat product monthly overview has no domestic sales levels")
    return sorted(found.values(), key=lambda row: row["date"])


def _japan_catalog(content):
    """Use official final product-month attachments, not time-series or annual tables."""
    entries = {}
    soup = BeautifulSoup(content, "html.parser")
    for anchor in soup.find_all("a", href=True):
        if "fileKind=0" not in anchor["href"] or "statInfId=" not in anchor["href"]:
            continue
        item = anchor
        for _ in range(4):
            item = item.parent
            if item is None:
                break
        if item is None:
            continue
        label = " ".join(item.get_text(" ", strip=True).split())
        m = re.search(r"調査年月 (20[0-9]{2})年([0-9]{1,2})月 公開（更新）日 (20[0-9]{2}-[0-9]{2}-[0-9]{2})", label)
        if not m or "確報" not in label or "製品月表" not in label:
            continue
        period = f"{m[1]}-{int(m[2]):02d}-01"
        url = urljoin(ESTAT_JAPAN_CATALOG, anchor["href"])
        if period not in entries or m[3] > entries[period][0]:
            entries[period] = (m[3], url)
    return entries


def fetch_japan(session, today=None):
    # Each final workbook contains the reported month and 15 prior months.
    # Discover the latest vintage and walk backwards only as needed; newer
    # overlapping final rows win. Check continuity after combining workbooks.
    catalog = {}
    merged = {}
    used = []
    page = 0
    wanted = None
    cutoff = _last_completed(today).isoformat()
    while True:
        if wanted is None or wanted not in catalog:
            page += 1
            if page > 10:
                raise ValueError("e-Stat catalog did not cover the full monthly history")
            url = ESTAT_JAPAN_CATALOG + f"&page={page}"
            entries = _japan_catalog(_get(session, url).content)
            if not entries or not (set(entries) - set(catalog)):
                raise ValueError("e-Stat final product monthly catalog exhausted")
            catalog.update({period: item for period, item in entries.items() if period <= cutoff})
            if wanted is None:
                wanted = max(catalog)
            if wanted not in catalog:
                continue
        release, url = catalog[wanted]
        rows = _japan_rows(_get(session, url).content, today)
        if rows[-1]["date"] != wanted:
            raise ValueError(f"e-Stat report month {wanted} does not match workbook")
        for row in rows:
            merged.setdefault(row["date"], row)
        used.append(url)
        first = rows[0]["date"]
        if first <= START:
            break
        y, m = map(int, first[:7].split("-"))
        wanted = f"{y - (m == 1):04d}-{12 if m == 1 else m - 1:02d}-01"
    rows = validate_rows(merged.values(), "kl")
    latest = rows[-1]["date"][:7]
    latest_release = catalog[rows[-1]["date"]][0]
    return {
        "rows": rows, "native_unit": "kl",
        "source_urls": [ESTAT_JAPAN_CATALOG, *used],
        "vintage": f"METI final Petroleum Statistics release {latest_release}; data through {latest}.",
        "validation_note": f"Exact product monthly overview 国内向販売 level, gasoline/jet fuel oil/gas oil kl columns; latest {rows[-1]['gasoline']}, {rows[-1]['jet_fuel']}, {rows[-1]['diesel']} kl.",
    }


def _knoc_month(value, prior=None):
    text = str(value).replace("\u00a0", " ").strip()
    match = re.search(r"(\d{2,4})\s*년\s*(\d{1,2})\s*월", text)
    if match:
        year = int(match.group(1))
        year += 2000 if year < 100 else 0
        return date(year, int(match.group(2)), 1).isoformat()
    match = re.search(r"(\d{1,2})\s*월", text)
    if match and prior:
        year = int(prior[:4]) + (1 if int(match.group(1)) == 1 else 0)
        return date(year, int(match.group(1)), 1).isoformat()
    return None


def _knoc_rows(content, today=None):
    if isinstance(content, bytes):
        # Current Petronet answers are UTF-8 even though older extracts used
        # EUC-KR; retain the latter as a compatibility fallback.
        text = content.decode("utf-8", errors="replace")
        if "제품" not in text and "천" not in text:
            text = content.decode("euc-kr", errors="replace")
    else:
        text = str(content)
    if not re.search(r"천\s*Bbl|thousand\s*barrel", text, flags=re.I):
        raise ValueError("KNOC extract does not declare thousand-barrel units")
    soup = BeautifulSoup(text, "html.parser")
    table = None
    headers = None
    expected = ["휘발유", "등유", "경유", "A중유", "B중유", "C중유", "납사", "용제", "항공유", "LPG", "아스팔트", "윤활유", "기타제품", "부생연료유", "바이오연료"]
    for candidate in soup.find_all("table"):
        cells = [x.get_text(" ", strip=True) for x in candidate.find_all("tr")[0].find_all(["th", "td"])] if candidate.find_all("tr") else []
        if cells[:2] == ["월", "제품명"] and all(label in cells for label in ("휘발유", "경유", "항공유")):
            table, headers = candidate, cells
            break
    if table is None:
        raise ValueError("KNOC KDCQ0200 extract is missing the expected Korean product header")
    actual = headers[2:-1]
    if actual != expected:
        raise ValueError(f"KNOC product headers changed: {actual!r}")
    # The requested code order is the publisher's documented column order;
    # validating all labels above confirms code-to-product positions live.
    rows = {}
    prior = None
    for tr in table.find_all("tr")[1:]:
        cells = tr.find_all(["th", "td"])
        if not cells:
            continue
        period = _knoc_month(cells[0].get_text(" ", strip=True), prior)
        if not period:
            continue  # percentage-share row
        values = [parse_number(cell.get_text(" ", strip=True)) for cell in cells[1:]]
        if len(values) < len(expected) + 1:
            raise ValueError(f"KNOC row {period} has fewer product columns than its header")
        values = values[: len(expected)]
        selected = {"gasoline": values[0], "jet_fuel": values[8], "diesel": values[2]}
        if all(value is None for value in selected.values()):
            continue
        if any(value is None for value in selected.values()):
            raise ValueError(f"KNOC row {period} has an incomplete gasoline/jet/diesel set")
        rows[period] = {"date": period, **selected}
        prior = period
    cutoff = _last_completed(today)
    rows = {period: row for period, row in rows.items() if date.fromisoformat(period) <= cutoff}
    if not rows:
        raise ValueError("KNOC extract contains no completed monthly rows")
    return validate_rows(rows.values(), "thousand barrels")


def fetch_south_korea(session, today=None):
    cutoff = _last_completed(today)
    params = {"term": "m", "by": "2020", "bq": "3", "bm": "07", "ay": str(cutoff.year), "aq": str((cutoff.month - 1) // 3 + 1), "am": f"{cutoff.month:02d}", "ProdCDList": ",".join(KNOC_CODES)}
    url = KNOC_URL + "?" + urlencode(params)
    response = _get(session, url)
    rows = _knoc_rows(response.content, today)
    latest = rows[-1]["date"][:7]
    return {
        "rows": rows,
        "native_unit": "thousand barrels",
        "source_urls": [url],
        "vintage": f"KNOC Petronet KDCQ0200 retrieved {_today(today).isoformat()}; data through {latest}.",
        "validation_note": f"KDCQ0200 monthly national product extract; returned headers confirm gasoline 휘발유, aviation fuel 항공유 and diesel 경유 positions for requested product codes. Final native row {latest}: {rows[-1]['gasoline']}, {rows[-1]['jet_fuel']}, {rows[-1]['diesel']} thousand barrels.",
    }

