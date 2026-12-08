"""Fetch e-Stat Japanese retail rice prices (1001 Koshihikari, 1002 Non-Koshihikari, 5 kg)
for 2024-04 .. 2025-03 and cache normalized CSVs for the retail experiment.

Source attribution (required by e-Stat terms of use):
「小売物価統計調査(動向編)」(総務省統計局) を加工して作成
"""
from __future__ import annotations

import argparse
import csv
import html as html_lib
import json
import os
from pathlib import Path
import re
import statistics
import urllib.parse
import urllib.request

import xlrd

HERE = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = HERE / "data"

# e-Stat month parameter mapping for 小売物価統計調査(動向編)
MONTH_CODES = {
    1: "11010301",
    2: "11010302",
    3: "11010303",
    4: "12040604",
    5: "12040605",
    6: "12040606",
    7: "23070907",
    8: "23070908",
    9: "23070909",
    10: "24101210",
    11: "24101211",
    12: "24101212",
}

TARGET_MONTHS = [
    (2024, 4), (2024, 5), (2024, 6), (2024, 7), (2024, 8), (2024, 9),
    (2024, 10), (2024, 11), (2024, 12), (2025, 1), (2025, 2), (2025, 3),
]

# Japanese regional block by prefecture code (first 2 digits of JIS city code)
def region_of_city_code(city_code: str) -> str:
    pref = int(city_code[:2])
    if pref == 1:
        return "Hokkaido"
    if 2 <= pref <= 7:
        return "Tohoku"
    if 8 <= pref <= 14:
        return "Kanto"
    if 15 <= pref <= 23:
        return "Chubu"
    if 24 <= pref <= 30:
        return "Kinki"
    if 31 <= pref <= 35:
        return "Chugoku"
    if 36 <= pref <= 39:
        return "Shikoku"
    return "Kyushu_Okinawa"


# Major population-ranked Japanese cities (used to sort cities roughly by population
# so large stores map to major metro cities, per Section 3.2).
POP_RANK_PREFIXES = [
    "13100",  # Tokyo Ku-area
    "14100",  # Yokohama
    "27100",  # Osaka
    "23100",  # Nagoya
    "01100",  # Sapporo
    "40130",  # Fukuoka
    "14130",  # Kawasaki
    "28100",  # Kobe
    "26100",  # Kyoto
    "11100",  # Saitama
    "34100",  # Hiroshima
    "04100",  # Sendai
    "12100",  # Chiba
    "40100",  # Kitakyushu
    "27140",  # Sakai
    "15100",  # Niigata
    "22130",  # Hamamatsu
    "43100",  # Kumamoto
    "14150",  # Sagamihara
    "33100",  # Okayama
    "22100",  # Shizuoka
    "46201",  # Kagoshima
    "12204",  # Funabashi
    "13201",  # Hachioji
    "11203",  # Kawaguchi
    "28201",  # Himeji
    "09201",  # Utsunomiya
    "38201",  # Matsuyama
    "27207",  # Higashiosaka
    "12207",  # Matsudo
]


def city_sort_key(city_code: str, city_name_en: str) -> tuple[int, str, str]:
    try:
        idx = POP_RANK_PREFIXES.index(city_code)
    except ValueError:
        idx = 1000
    return (idx, city_code, city_name_en)


def fetch_url(url: str, timeout: int = 45, retries: int = 3) -> bytes:
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "UltraverseRetailDemo/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except Exception as err:
            last_err = err
            if attempt < retries:
                import time
                time.sleep(attempt * 2)
    raise RuntimeError(f"Failed to fetch {url} after {retries} attempts: {last_err}") from last_err


def find_table1_stat_inf_id(year: int, month: int) -> str:
    url = (
        "https://www.e-stat.go.jp/stat-search/files?"
        f"page=1&layout=datalist&cycle=1&toukei=00200571&tstat=000000680001"
        f"&tclass1val=0&year={year}0&month={MONTH_CODES[month]}&result_back=1"
    )
    page = fetch_url(url).decode("utf-8", "ignore")
    # First entry matching 1001 うるち米 ... (Cities with Prefectural Government and Pop >= 150k)
    pattern = re.compile(
        r"1001.*?うるち米.*?statInfId=([0-9]+)(?:&amp;|&)fileKind=4",
        re.S,
    )
    m = pattern.search(page)
    if not m:
        raise RuntimeError(f"Could not find Table 1 (1001 rice) statInfId for {year}-{month:02d}")
    return m.group(1)


def parse_table1_xls(raw: bytes, ym: str) -> tuple[dict[str, tuple[str, str]], dict[tuple[str, str], int]]:
    wb = xlrd.open_workbook(file_contents=raw)
    sh = wb.sheet_by_index(0)

    # Locate city code row (5-digit numeric strings like '01100') and JP/EN city names
    code_row = None
    for r in range(min(20, sh.nrows)):
        hits = 0
        for c in range(sh.ncols):
            v = str(sh.cell_value(r, c)).strip()
            if re.fullmatch(r"\d{5}", v):
                hits += 1
        if hits >= 20:
            code_row = r
            break
    if code_row is None:
        raise RuntimeError(f"Could not find 5-digit city code row in e-Stat sheet for {ym}")

    # Find JP name row and EN name row below code_row
    jp_row = code_row + 2
    en_row = code_row + 3

    city_cols: dict[int, str] = {}
    cities: dict[str, tuple[str, str]] = {}
    for c in range(sh.ncols):
        code = str(sh.cell_value(code_row, c)).strip()
        if re.fullmatch(r"\d{5}", code):
            jp = str(sh.cell_value(jp_row, c)).strip().replace("\n", "")
            en = str(sh.cell_value(en_row, c)).strip().replace("\n", "")
            city_cols[c] = code
            cities[code] = (jp, en)

    # Find rows for item codes 1001 and 1002
    prices: dict[tuple[str, str], int] = {}
    for r in range(en_row + 1, sh.nrows):
        item_code = None
        for c in range(min(10, sh.ncols)):
            raw_val = sh.cell_value(r, c)
            if isinstance(raw_val, (int, float)) and int(raw_val) in (1001, 1002):
                item_code = str(int(raw_val))
                break
            if isinstance(raw_val, str) and raw_val.strip() in ("1001", "1002"):
                item_code = raw_val.strip()
                break
        if item_code is None:
            continue

        for c, city_code in city_cols.items():
            val = sh.cell_value(r, c)
            if isinstance(val, (int, float)) and val > 0:
                prices[(city_code, item_code)] = int(round(val))
            elif isinstance(val, str):
                cleaned = val.strip().replace(",", "")
                if re.fullmatch(r"\d+(?:\.\d+)?", cleaned):
                    v = float(cleaned)
                    if v > 0:
                        prices[(city_code, item_code)] = int(round(v))

    return cities, prices


def fetch_estat_via_public_xls(cache_dir: Path) -> tuple[dict[str, tuple[str, str]], dict[tuple[str, str, str], int]]:
    xls_dir = cache_dir / "estat_xls"
    xls_dir.mkdir(parents=True, exist_ok=True)

    all_cities: dict[str, tuple[str, str]] = {}
    all_prices: dict[tuple[str, str, str], int] = {}

    for year, month in TARGET_MONTHS:
        ym = f"{year}-{month:02d}"
        cached_xls = xls_dir / f"table1_{ym}.xls"
        if cached_xls.exists():
            raw = cached_xls.read_bytes()
        else:
            sid = find_table1_stat_inf_id(year, month)
            dl_url = f"https://www.e-stat.go.jp/stat-search/file-download?statInfId={sid}&fileKind=4"
            print(f"[e-stat] downloading {ym} (statInfId={sid})...", flush=True)
            raw = fetch_url(dl_url)
            cached_xls.write_bytes(raw)

        cities, month_prices = parse_table1_xls(raw, ym)
        all_cities.update(cities)
        for (city_code, item_code), yen in month_prices.items():
            all_prices[(city_code, ym, item_code)] = yen

    return all_cities, all_prices


def fetch_estat_via_api(app_id: str) -> tuple[dict[str, tuple[str, str]], dict[tuple[str, str, str], int]]:
    base = "https://api.e-stat.go.jp/rest/3.0/app/json/getStatsData"
    params = urllib.parse.urlencode({
        "appId": app_id,
        "statsDataId": "0003421913",
        "cdCat01": "01001,01002",
        "cdTimeFrom": "2024000404",
        "cdTimeTo": "2025000303",
        "limit": "100000",
    })
    payload = json.loads(fetch_url(f"{base}?{params}").decode("utf-8"))
    stat_data = payload["GET_STATS_DATA"]["STATISTICAL_DATA"]

    all_cities: dict[str, tuple[str, str]] = {}
    for cls in stat_data["CLASS_INF"]["CLASS_OBJ"]:
        if cls["@id"] == "area":
            objs = cls["CLASS"]
            if isinstance(objs, dict):
                objs = [objs]
            for o in objs:
                code = o["@code"]
                if re.fullmatch(r"\d{5}", code):
                    all_cities[code] = (o["@name"], o["@name"])

    all_prices: dict[tuple[str, str, str], int] = {}
    values = stat_data["DATA_INF"]["VALUE"]
    if isinstance(values, dict):
        values = [values]
    for row in values:
        city_code = row.get("@area", "")
        cat = row.get("@cat01", "")
        t = row.get("@time", "")
        v = row.get("$", "")
        if city_code not in all_cities or cat not in ("01001", "01002"):
            continue
        if not re.fullmatch(r"\d+(?:\.\d+)?", str(v)):
            continue
        ym = f"{t[:4]}-{t[6:8]}"
        item_code = cat[1:]  # '1001' or '1002'
        all_prices[(city_code, ym, item_code)] = int(round(float(v)))

    return all_cities, all_prices


def build_rice_price_csv(data_dir: Path, app_id: str | None = None) -> tuple[Path, Path]:
    data_dir.mkdir(parents=True, exist_ok=True)
    if app_id:
        all_cities, raw_prices = fetch_estat_via_api(app_id)
    else:
        all_cities, raw_prices = fetch_estat_via_public_xls(data_dir)

    yms = [f"{y}-{m:02d}" for y, m in TARGET_MONTHS]
    sorted_cities = sorted(
        all_cities.items(),
        key=lambda kv: city_sort_key(kv[0], kv[1][1]),
    )

    # Precompute regional and national medians per (ym, item_code) for missing imputation
    region_bucket: dict[tuple[str, str, str], list[int]] = {}
    national_bucket: dict[tuple[str, str], list[int]] = {}
    for (city_code, ym, item_code), yen in raw_prices.items():
        reg = region_of_city_code(city_code)
        region_bucket.setdefault((reg, ym, item_code), []).append(yen)
        national_bucket.setdefault((ym, item_code), []).append(yen)

    cities_csv = data_dir / "cities_estat.csv"
    with cities_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["city_rank", "city_code", "city_name_jp", "city_name_en", "region"])
        for rank, (code, (jp, en)) in enumerate(sorted_cities, 1):
            w.writerow([rank, code, jp, en, region_of_city_code(code)])

    prices_csv = data_dir / "rice_price_estat.csv"
    imputed_count = 0
    total_rows = 0
    with prices_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["city_code", "city_name_en", "region", "ym", "item_code", "yen", "imputed"])
        for code, (_jp, en) in sorted_cities:
            reg = region_of_city_code(code)
            for ym in yms:
                for item_code in ("1001", "1002"):
                    total_rows += 1
                    yen = raw_prices.get((code, ym, item_code))
                    imputed = 0
                    if yen is None:
                        imputed = 1
                        imputed_count += 1
                        vals = region_bucket.get((reg, ym, item_code)) or national_bucket[(ym, item_code)]
                        yen = int(round(statistics.median(vals)))
                    w.writerow([code, en, reg, ym, item_code, yen, imputed])

    print(
        f"[e-stat] wrote {cities_csv.name} ({len(sorted_cities)} cities) and "
        f"{prices_csv.name} ({total_rows} rows, {imputed_count} imputed)"
    )
    # Print Tokyo Koshihikari price trajectory to verify the 2024-2025 surge
    tokyo_series = [
        (ym, raw_prices.get(("13100", ym, "1001")))
        for ym in yms
    ]
    print("[e-stat] Tokyo (13100) Koshihikari 5kg trajectory:", tokyo_series)
    return cities_csv, prices_csv


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--estat-app-id", default=os.environ.get("ESTAT_APP_ID"))
    args = parser.parse_args()
    build_rice_price_csv(args.data_dir, args.estat_app_id)


if __name__ == "__main__":
    main()
