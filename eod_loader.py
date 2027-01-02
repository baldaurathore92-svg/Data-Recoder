#!/usr/bin/env python3
"""Load NSE's official end-of-day data into SQLite: the cash bhavcopy, the F&O futures list and the
corporate actions.

- Cash: every EQ and BE row of sec_bhavdata_full with all its columns (previous close, OHLC, last
  price, average price, volume, turnover, number of trades, delivery).
- F&O: one row per future (stock and index) and trading day from NSE's F&O bhavcopy, so every day
  has the F&O list that was in force on that day.
- Corporate actions: NSE's list of bonus, split, dividend, rights, demerger and other actions.

A partial or malformed file is rejected as a whole, so a session is either fully stored or absent.
Run: `python3 eod_loader.py [--sessions N]` (default: the latest 21 sessions); install.sh schedules it
daily at 18:45 and 20:15 IST. Each run first adds NSE's published holidays to data/nse_holidays.txt
(nse_calendar). Data: data/eod.db (or EOD_DB_PATH). The run fails when a trading day's cash or F&O
file is missing or invalid, when corporate actions cannot be read, or when the newest stored session
is more than 5 days old.

After the sync, even a failed one, eod_extras.py adds the F&O ban, MWPL, participant OI, FII/DII, bulk
and block deals, the option bhavcopy with IV and PCR, and the Nifty 200 sectors (EOD_EXTRAS=0: off).
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import math
import os
import re
import sqlite3
import time
import zipfile
from pathlib import Path
from xml.etree import ElementTree

import requests

import nse_calendar

BASE = Path(__file__).resolve().parent
DATA = BASE / "data"
DB = Path(os.getenv("EOD_DB_PATH", DATA / "eod.db"))
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
UA = {"User-Agent": "Mozilla/5.0 Chrome/124 Safari/537.36", "Referer": "https://www.nseindia.com/"}
BHAV = "https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{:%d%m%Y}.csv"
# The older cash bhavcopy: no average price and no delivery. Read only for a regular day whose full
# bhavcopy NSE does not have (the Muhurat session of 2021-11-04 is served as the 2021-11-03 file).
BHAV_OLD = "https://nsearchives.nseindia.com/content/historical/EQUITIES/{y}/{m}/cm{d}bhav.csv.zip"
BHAV_OLD_COLUMNS = {
    "SYMBOL",
    "SERIES",
    "OPEN",
    "HIGH",
    "LOW",
    "CLOSE",
    "LAST",
    "PREVCLOSE",
    "TOTTRDQTY",
    "TOTTRDVAL",
    "TIMESTAMP",
    "TOTALTRADES",
}
FO_UDIFF = "https://nsearchives.nseindia.com/content/fo/BhavCopy_NSE_FO_0_0_0_{:%Y%m%d}_F_0000.csv.zip"
FO_OLD = "https://nsearchives.nseindia.com/content/historical/DERIVATIVES/{y}/{m}/fo{d}bhav.csv.zip"
# F&O market activity report: contract-wise futures with close and OI, but no OI change. Read only for a
# day NSE has neither bhavcopy for (fo30MAR2021bhav.csv.zip is missing from its archive).
FO_ACTIVITY = "https://nsearchives.nseindia.com/archives/fo/mkt/fo{:%d%m%Y}.zip"
CORP_ACTIONS = (
    "https://www.nseindia.com/api/corporates-corporateActions?index=equities&from_date={}&to_date={}"
)
SERIES = ("EQ", "BE")  # BE: trade-for-trade, every trade is delivered; NSE leaves its delivery blank
# Fewest EQ rows a complete file can have; a shorter file is treated as a truncated download. NSE listed
# about 1,380 EQ symbols in July 2020 and 2,800 in 2026; the 90% neighbour rule catches the rest.
MIN_EQ_ROWS = int(os.getenv("EOD_MIN_EQ_ROWS", "1000"))
# Fewest stock futures a complete F&O file can have (NSE lists about 180 to 230).
MIN_FO_STOCKS = int(os.getenv("EOD_MIN_FO_STOCKS", "100"))
OHLC_TOLERANCE = 1e-6  # rupees; only float rounding, never a real price gap
AVG_PRICE_TOLERANCE = 0.01  # the average price is rounded; it may sit 1% outside low-high, not more
# Until this IST time a missing bhavcopy for today is "not published yet", not a failure. The 18:45 run
# and a catch-up run after a reboot then pass; the 20:15 run still reports a file that never came.
TODAY_DEADLINE = os.getenv("EOD_TODAY_DEADLINE", "20:00")
# Months of corporate actions asked again on every run: announcements for them still change.
CORP_ACTION_REFRESH_MONTHS = 2
REQUIRED_COLUMNS = {
    "SYMBOL",
    "SERIES",
    "DATE1",
    "PREV_CLOSE",
    "OPEN_PRICE",
    "HIGH_PRICE",
    "LOW_PRICE",
    "LAST_PRICE",
    "CLOSE_PRICE",
    "AVG_PRICE",
    "TTL_TRD_QNTY",
    "TURNOVER_LACS",
    "NO_OF_TRADES",
    "DELIV_QTY",
    "DELIV_PER",
}
FO_UDIFF_COLUMNS = {"TradDt", "FinInstrmTp", "TckrSymb", "XpryDt", "ClsPric", "UndrlygPric", "OpnIntrst"}
FO_OLD_COLUMNS = {"INSTRUMENT", "SYMBOL", "EXPIRY_DT", "CLOSE", "OPEN_INT", "CHG_IN_OI", "TIMESTAMP"}
FO_ACTIVITY_COLUMNS = {"INSTRUMENT", "SYMBOL", "EXP_DATE", "CLOSE_PRICE", "OPEN_INT*"}
SCHEMA = """
CREATE TABLE IF NOT EXISTS eod_bhavcopy(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    series TEXT NOT NULL,
    prev_close REAL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    last_price REAL,
    close REAL NOT NULL,
    avg_price REAL,
    tot_vol INTEGER NOT NULL,
    turnover_lacs REAL,
    no_of_trades INTEGER,
    deliv_qty INTEGER,
    deliv_pct REAL,
    PRIMARY KEY(trade_date, symbol, series)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_eod_symbol ON eod_bhavcopy(symbol, trade_date);
CREATE TABLE IF NOT EXISTS eod_sessions(
    trade_date TEXT PRIMARY KEY,
    row_count INTEGER NOT NULL,
    eq_rows INTEGER NOT NULL,
    downloaded_ts REAL NOT NULL,
    complete INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS eod_non_sessions(
    trade_date TEXT PRIMARY KEY,
    checked_ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS fo_futures(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    inst_type TEXT NOT NULL,
    near_expiry TEXT NOT NULL,
    dte INTEGER NOT NULL,
    near_close REAL NOT NULL,
    underlying_close REAL,
    basis_pct REAL,
    near_oi INTEGER NOT NULL,
    near_oi_change INTEGER,
    total_oi INTEGER NOT NULL,
    total_oi_change INTEGER,
    contracts INTEGER NOT NULL,
    rollover_pct REAL NOT NULL,
    PRIMARY KEY(trade_date, symbol, inst_type)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS fo_sessions(
    trade_date TEXT PRIMARY KEY,
    row_count INTEGER NOT NULL,
    stock_futures INTEGER NOT NULL,
    downloaded_ts REAL NOT NULL,
    complete INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS corp_actions(
    ex_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    subject TEXT NOT NULL,
    series TEXT,
    kind TEXT NOT NULL,
    ratio_new INTEGER,
    ratio_old INTEGER,
    face_from REAL,
    face_to REAL,
    amount REAL,
    record_date TEXT,
    company TEXT,
    isin TEXT,
    PRIMARY KEY(ex_date, symbol, subject)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_ca_symbol ON corp_actions(symbol, ex_date);
CREATE TABLE IF NOT EXISTS corp_action_months(
    month TEXT PRIMARY KEY,
    synced_ts REAL NOT NULL
);
"""


# --- Parsing ---


def read_csv(text: str) -> list[dict[str, str]]:
    """CSV rows as dicts with keys and values stripped, because NSE pads its columns with spaces."""
    return [
        {key.strip(): (value or "").strip() for key, value in row.items() if key}
        for row in csv.DictReader(io.StringIO(text))
    ]


XLSX_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
XLSX_MAX_PART_BYTES = 64 << 20  # a real bhavcopy sheet is about 1 MB


def read_xlsx(content: bytes) -> list[dict[str, str]]:
    """The first sheet of an Excel workbook as read_csv() would give the same table as CSV.

    NSE serves a few old bhavcopies (sec_bhavdata_full_08082022.csv) as .xlsx under the .csv name, with
    the same columns. Cells are placed by their column letters, so an empty cell stays empty; numbers
    keep Excel's text (68.790000000000006 reads as the same float as 68.79). Raises ValueError for
    anything that is not such a workbook.
    """
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as book:
            parts = {}
            for name in ("xl/sharedStrings.xml", "xl/worksheets/sheet1.xml"):
                if name in book.namelist():
                    if book.getinfo(name).file_size > XLSX_MAX_PART_BYTES:
                        raise ValueError(f"{name} is too large")
                    parts[name] = book.read(name)
    except zipfile.BadZipFile as exc:
        raise ValueError(f"not a workbook: {exc}") from exc
    if "xl/worksheets/sheet1.xml" not in parts:
        raise ValueError("workbook has no first sheet")
    strings = []
    if "xl/sharedStrings.xml" in parts:
        for item in ElementTree.fromstring(parts["xl/sharedStrings.xml"]).iter(XLSX_NS + "si"):
            strings.append("".join(t.text or "" for t in item.iter(XLSX_NS + "t")))
    table = []
    for row in ElementTree.fromstring(parts["xl/worksheets/sheet1.xml"]).iter(XLSX_NS + "row"):
        cells = {}
        for cell in row.iter(XLSX_NS + "c"):
            column = "".join(ch for ch in cell.get("r", "") if ch.isalpha())
            kind, value = cell.get("t"), cell.find(XLSX_NS + "v")
            if kind == "s" and value is not None:
                text = strings[int(value.text)]
            elif kind == "inlineStr":
                text = "".join(t.text or "" for t in cell.iter(XLSX_NS + "t"))
            else:
                text = value.text if value is not None and value.text else ""
            cells[column] = text.strip()
        table.append(cells)
    if not table:
        return []
    header = {column: name for column, name in table[0].items() if name}
    return [{name: cells.get(column, "") for column, name in header.items()} for cells in table[1:]]


def number(value, cast=float):
    """`value` read through float() and then `cast`; None for blanks and placeholders such as "-"."""
    if isinstance(value, bool):
        return None
    try:
        return cast(float(value))
    except (TypeError, ValueError, OverflowError):
        return None


def finite(value) -> bool:
    return value is not None and math.isfinite(float(value))


def parse_trade_date(value: str) -> str | None:
    """DATE1 (for example 02-Jan-2026, or already ISO) as an ISO date; None when it is not a date."""
    for fmt in ("%d-%b-%Y", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime((value or "").strip().title(), fmt).date().isoformat()
        except ValueError:
            pass
    return None


def get(url: str) -> requests.Response:
    return requests.get(url, headers=UA, timeout=30)


# --- Database ---


def connect() -> sqlite3.Connection:
    DB.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB, timeout=10)
    conn.row_factory = sqlite3.Row
    # Rollback journal instead of WAL: the sandboxed API opens this file read-only in a directory
    # it cannot write to, and a WAL reader would have to create the `-shm` file there.
    conn.execute("PRAGMA journal_mode=DELETE")
    # FULL sync so that a committed session survives a power cut.
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA busy_timeout=10000")
    conn.executescript(SCHEMA)
    conn.commit()
    return conn


# --- Cash Bhavcopy ---


def fetch(day: dt.date, minimum: tuple[int, int] | None = None, probe: bool = False) -> list[tuple]:
    """Download one cash session and return its EQ and BE rows; [] when NSE has no file (HTTP 404).

    Rows are (trade_date, symbol, series, prev_close, open, high, low, last_price, close, avg_price,
    tot_vol, turnover_lacs, no_of_trades, deliv_qty, deliv_pct). `probe=True` asks about a weekend or
    holiday: NSE then often serves another session's file under the requested date, so a file dated
    another day means "no session" ([]). The file may be CSV or, for a few old days, an Excel workbook.
    A regular day whose full bhavcopy is missing or dated another day is read from the older cash
    bhavcopy when NSE has that one for the day; its average price and delivery are NULL. NSE's average
    price 0.00 (GTLINFRA on 2020-07-13) means "not computed" and is stored as NULL.

    Other HTTP errors are raised. The whole file is rejected with ValueError when a required column is
    missing; when a kept row has a blank symbol, an unreadable DATE1, a missing, non-finite or
    non-positive price, a high below its low, an open or close outside low-high, an average price more
    than 1% outside low-high, a missing or negative volume, a negative turnover or trade count, a
    row with half-blank or out-of-range delivery data, a delivery above the traded quantity, or a duplicate
    (symbol, series); when it has fewer than MIN_EQ_ROWS EQ rows, or `minimum` = (EQ rows, all rows) is
    given and the file has fewer of both; or when DATE1 is not `day`.
    """
    response = get(BHAV.format(day))
    raw = None
    if response.status_code != 404:
        response.raise_for_status()
        if response.content[:4] == b"PK\x03\x04":
            raw = read_xlsx(response.content)
        else:
            raw = read_csv(response.content.decode("utf-8-sig", "replace"))
    # Fall back only when the file is missing or entirely another day's; a malformed one is an error.
    file_dates = {parse_trade_date(item.get("DATE1", "")) for item in raw or []} - {None}
    if not probe and (raw is None or (file_dates and day.isoformat() not in file_dates)):
        raw = fetch_old_bhavcopy(day) or raw
    if raw is None:
        return []
    if not raw or not REQUIRED_COLUMNS.issubset(raw[0]):
        raise ValueError(f"unexpected NSE bhavcopy columns for {day}")

    rows = []
    keys = set()
    dates = set()
    eq_rows = 0
    for item in raw:
        series = item.get("SERIES", "").upper()
        if series not in SERIES:
            continue
        symbol = item["SYMBOL"].strip().upper()
        actual_date = parse_trade_date(item.get("DATE1", ""))
        open_price, high, low, close = (
            number(item.get(k)) for k in ("OPEN_PRICE", "HIGH_PRICE", "LOW_PRICE", "CLOSE_PRICE")
        )
        traded = number(item.get("TTL_TRD_QNTY"), int)
        if not symbol or actual_date is None or None in (open_price, high, low, close, traded):
            raise ValueError(f"incomplete required EOD row for {symbol or '<blank>'} {series} on {day}")
        if not all(finite(v) for v in (open_price, high, low, close)):
            raise ValueError(f"non-finite price EOD row for {symbol} {series} on {day}")
        if min(open_price, high, low, close) <= 0 or traded < 0:
            raise ValueError(f"invalid price/volume EOD row for {symbol} {series} on {day}")
        # A valid bhavcopy always has low <= open, close <= high and delivery <= traded quantity; a row
        # that breaks any of them is corrupt, so the whole file is rejected (OHLC_TOLERANCE absorbs
        # float rounding).
        if high < low - OHLC_TOLERANCE:
            raise ValueError(f"EOD row for {symbol} {series} on {day} has high {high} below low {low}")
        for name, price in (("open", open_price), ("close", close)):
            if not low - OHLC_TOLERANCE <= price <= high + OHLC_TOLERANCE:
                raise ValueError(
                    f"EOD row for {symbol} {series} on {day} has {name} {price} outside low {low} - high {high}"
                )
        prev_close, last_price, avg_price, turnover = (
            number(item.get(k)) for k in ("PREV_CLOSE", "LAST_PRICE", "AVG_PRICE", "TURNOVER_LACS")
        )
        trades = number(item.get("NO_OF_TRADES"), int)
        if avg_price == 0:
            avg_price = None  # NSE did not compute it
        for name, value in (("prev_close", prev_close), ("last_price", last_price), ("avg_price", avg_price)):
            if value is not None and (not finite(value) or value <= 0):
                raise ValueError(f"invalid {name} EOD row for {symbol} {series} on {day}")
        if avg_price is not None and not (
            low * (1 - AVG_PRICE_TOLERANCE) <= avg_price <= high * (1 + AVG_PRICE_TOLERANCE)
        ):
            raise ValueError(
                f"EOD row for {symbol} {series} on {day} has average price {avg_price} outside low-high"
            )
        if (turnover is not None and (not finite(turnover) or turnover < 0)) or (
            trades is not None and trades < 0
        ):
            raise ValueError(f"invalid turnover or trade count EOD row for {symbol} {series} on {day}")
        delivery_qty = number(item.get("DELIV_QTY"), int)
        delivery_pct = number(item.get("DELIV_PER"))
        # NSE leaves both delivery columns blank ("-") for BE rows and for the odd thinly traded EQ row
        # (GSEC10ABSL on 2026-09-11: 2 shares). Blank stays NULL; one blank, or a bad value, is corrupt.
        blank = (item.get("DELIV_QTY") or "-") == "-" and (item.get("DELIV_PER") or "-") == "-"
        if not blank:
            if (
                delivery_qty is None
                or delivery_qty < 0
                or delivery_pct is None
                or not finite(delivery_pct)
                or not 0 <= delivery_pct <= 100
            ):
                raise ValueError(f"invalid delivery EOD row for {symbol} {series} on {day}")
            if delivery_qty > traded:
                raise ValueError(
                    f"EOD row for {symbol} {series} on {day} delivers {delivery_qty} of {traded} traded"
                )
        if (symbol, series) in keys:
            raise ValueError(f"duplicate {series} symbol {symbol} on {day}")
        keys.add((symbol, series))
        dates.add(actual_date)
        eq_rows += series == "EQ"
        rows.append(
            (
                actual_date,
                symbol,
                series,
                prev_close,
                open_price,
                high,
                low,
                last_price,
                close,
                avg_price,
                traded,
                turnover,
                trades,
                delivery_qty,
                delivery_pct,
            )
        )

    if probe and day.isoformat() not in dates:
        return []  # another session's file: no session on this day
    if eq_rows < MIN_EQ_ROWS:
        raise ValueError(
            f"partial NSE EQ bhavcopy for {day}: {eq_rows} EQ rows, require at least {MIN_EQ_ROWS}"
        )
    if minimum and eq_rows < minimum[0] and len(rows) < minimum[1]:
        raise ValueError(
            f"partial NSE bhavcopy for {day}: {eq_rows} EQ and {len(rows)} EQ+BE rows, "
            f"require at least {minimum[0]} or {minimum[1]}"
        )
    if dates != {day.isoformat()}:
        raise ValueError(f"NSE bhavcopy date mismatch for {day}: {sorted(dates)}")
    return rows


def fetch_old_bhavcopy(day: dt.date) -> list[dict[str, str]] | None:
    """The older cash bhavcopy of `day` as rows in the full bhavcopy's columns, None when NSE has none.

    Turnover is converted from rupees to lakhs and rounded to 2 decimals like the full file; the
    average price and delivery columns are blank ("-").
    """
    response = get(
        BHAV_OLD.format(y=day.year, m=day.strftime("%b").upper(), d=day.strftime("%d%b%Y").upper())
    )
    if response.status_code == 404:
        return None
    response.raise_for_status()
    try:
        with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
            text = archive.read(archive.namelist()[0]).decode("utf-8-sig", "replace")
    except (zipfile.BadZipFile, IndexError, KeyError) as exc:
        raise ValueError(f"old NSE bhavcopy for {day} is not a readable zip") from exc
    raw = read_csv(text)
    if not raw or not BHAV_OLD_COLUMNS.issubset(raw[0]):
        raise ValueError(f"unexpected old NSE bhavcopy columns for {day}")
    rows = []
    for item in raw:
        value = number(item["TOTTRDVAL"])
        rows.append(
            {
                "SYMBOL": item["SYMBOL"],
                "SERIES": item["SERIES"],
                "DATE1": item["TIMESTAMP"],
                "PREV_CLOSE": item["PREVCLOSE"],
                "OPEN_PRICE": item["OPEN"],
                "HIGH_PRICE": item["HIGH"],
                "LOW_PRICE": item["LOW"],
                "LAST_PRICE": item["LAST"],
                "CLOSE_PRICE": item["CLOSE"],
                "AVG_PRICE": "-",
                "TTL_TRD_QNTY": item["TOTTRDQTY"],
                "TURNOVER_LACS": "" if value is None else f"{value / 1e5:.2f}",
                "NO_OF_TRADES": item["TOTALTRADES"],
                "DELIV_QTY": "-",
                "DELIV_PER": "-",
            }
        )
    return rows


def save_session(conn: sqlite3.Connection, day: dt.date, rows: list[tuple]):
    """Replace the day's cash rows and record their counts in one transaction.

    A crash therefore leaves either the previous rows or the complete new session, never a mix.
    """
    eq_rows = sum(row[2] == "EQ" for row in rows)
    with conn:
        conn.execute("DELETE FROM eod_bhavcopy WHERE trade_date=?", (day.isoformat(),))
        conn.executemany("INSERT INTO eod_bhavcopy VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        conn.execute(
            "INSERT OR REPLACE INTO eod_sessions VALUES(?,?,?,?,1)",
            (day.isoformat(), len(rows), eq_rows, time.time()),
        )


# --- F&O Futures ---


def _fo_number(value, cast=float, required=True, what="", day=None):
    result = number(value, cast)
    if result is None or not finite(result):
        if required:
            raise ValueError(f"F&O {what} unreadable on {day}: {value!r}")
        return None
    return result


def fetch_fo(day: dt.date, probe: bool = False) -> list[tuple]:
    """Download one F&O bhavcopy and return its futures as (symbol, inst_type, expiry, close,
    underlying_close, oi, oi_change) legs; [] when NSE has no file.

    NSE's UDiFF file is tried first; days before it existed use the older fo<DDMONYYYY>bhav file, which
    has no underlying price. A regular day with neither file uses the market activity report, which has
    no underlying price and no OI change either. `probe=True` treats a file of another day as "no
    session". A file with a malformed future, a date that is not `day` or fewer than MIN_FO_STOCKS stock
    futures is rejected with ValueError.
    """
    iso = day.isoformat()
    response = get(FO_UDIFF.format(day))
    udiff = response.status_code == 200
    if response.status_code == 404:
        response = get(
            FO_OLD.format(y=day.year, m=day.strftime("%b").upper(), d=day.strftime("%d%b%Y").upper())
        )
        if response.status_code == 404:
            # The report carries no date of its own, so it never decides whether a weekend had a session.
            return [] if probe else fetch_fo_activity(day)
    response.raise_for_status()
    try:
        archive = zipfile.ZipFile(io.BytesIO(response.content))
        text = archive.read(archive.namelist()[0]).decode("utf-8-sig", "replace")
    except (zipfile.BadZipFile, IndexError, KeyError) as exc:
        raise ValueError(f"F&O bhavcopy for {day} is not a readable zip") from exc
    raw = read_csv(text)
    if not raw or not (FO_UDIFF_COLUMNS if udiff else FO_OLD_COLUMNS).issubset(raw[0]):
        raise ValueError(f"unexpected NSE F&O bhavcopy columns for {day}")
    legs = []
    dates = set()
    for item in raw:
        if udiff:
            dates.add(item["TradDt"][:10])
            inst_type = item["FinInstrmTp"].upper()
            if inst_type not in ("STF", "IDF"):
                continue
            symbol, expiry = item["TckrSymb"].upper(), item["XpryDt"][:10]
            close = _fo_number(item["ClsPric"], what="close", day=day)
            underlying = _fo_number(item["UndrlygPric"], required=False)
            oi = _fo_number(item["OpnIntrst"], int, what="open interest", day=day)
            oi_change = _fo_number(item.get("ChngInOpnIntrst"), int, required=False)
        else:
            stamp = parse_trade_date(item["TIMESTAMP"])
            dates.add(stamp or item["TIMESTAMP"])
            inst_type = {"FUTSTK": "STF", "FUTIDX": "IDF"}.get(item["INSTRUMENT"].upper())
            if inst_type is None:
                continue
            symbol, expiry = item["SYMBOL"].upper(), parse_trade_date(item["EXPIRY_DT"]) or ""
            close = _fo_number(item["CLOSE"], what="close", day=day)
            underlying = None
            oi = _fo_number(item["OPEN_INT"], int, what="open interest", day=day)
            oi_change = _fo_number(item["CHG_IN_OI"], int, required=False)
        try:
            expiry_date = dt.date.fromisoformat(expiry)
        except ValueError as exc:
            raise ValueError(f"F&O expiry {expiry!r} for {symbol} on {day} is not a date") from exc
        if not symbol or close <= 0 or oi < 0 or expiry_date < day:
            raise ValueError(f"invalid F&O future {symbol or '<blank>'} on {day}")
        legs.append((symbol, inst_type, expiry_date.isoformat(), close, underlying, oi, oi_change))
    if probe and iso not in dates:
        return []
    if dates != {iso}:
        raise ValueError(f"NSE F&O bhavcopy date mismatch for {day}: {sorted(dates)[:5]}")
    stocks = len({leg[0] for leg in legs if leg[1] == "STF"})
    if stocks < MIN_FO_STOCKS:
        raise ValueError(
            f"partial NSE F&O bhavcopy for {day}: {stocks} stock futures, require {MIN_FO_STOCKS}"
        )
    return legs


def fetch_fo_activity(day: dt.date) -> list[tuple]:
    """Futures legs, as fetch_fo() returns them, from NSE's F&O market activity report for `day`
    (fo<DDMMYYYY>.csv inside fo<DDMMYYYY>.zip); [] when NSE has no report either."""
    response = get(FO_ACTIVITY.format(day))
    if response.status_code == 404:
        return []
    response.raise_for_status()
    member = f"fo{day:%d%m%Y}.csv"
    try:
        with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
            text = archive.read(member).decode("utf-8-sig", "replace")
    except (zipfile.BadZipFile, KeyError) as exc:
        raise ValueError(f"F&O market activity report for {day} has no {member}") from exc
    raw = read_csv(text)
    if not raw or not FO_ACTIVITY_COLUMNS.issubset(raw[0]):
        raise ValueError(f"unexpected NSE F&O market activity columns for {day}")
    legs = []
    for item in raw:
        inst_type = {"FUTSTK": "STF", "FUTIDX": "IDF"}.get(item["INSTRUMENT"].upper())
        if inst_type is None:
            continue  # index volatility futures and the closing footnote
        symbol = item["SYMBOL"].upper()
        try:
            expiry = dt.datetime.strptime(item["EXP_DATE"], "%d/%m/%Y").date()
        except ValueError as exc:
            raise ValueError(f"F&O expiry {item['EXP_DATE']!r} for {symbol} on {day} is not a date") from exc
        close = _fo_number(item["CLOSE_PRICE"], what="close", day=day)
        oi = _fo_number(item["OPEN_INT*"], int, what="open interest", day=day)
        if not symbol or close <= 0 or oi < 0 or expiry < day:
            raise ValueError(f"invalid F&O future {symbol or '<blank>'} on {day}")
        legs.append((symbol, inst_type, expiry.isoformat(), close, None, oi, None))
    stocks = len({leg[0] for leg in legs if leg[1] == "STF"})
    if stocks < MIN_FO_STOCKS:
        raise ValueError(
            f"partial NSE F&O market activity report for {day}: {stocks} stock futures, "
            f"require {MIN_FO_STOCKS}"
        )
    return legs


def fo_rows(day: dt.date, legs: list[tuple]) -> list[tuple]:
    """One row per (symbol, inst_type): the nearest expiry, and the totals over every expiry."""
    grouped: dict[tuple[str, str], list[tuple]] = {}
    for symbol, inst_type, expiry, close, underlying, oi, oi_change in legs:
        grouped.setdefault((symbol, inst_type), []).append((expiry, close, underlying, oi, oi_change))
    out = []
    for (symbol, inst_type), contracts in sorted(grouped.items()):
        contracts.sort()
        expiry, close, underlying, near_oi, near_change = contracts[0]
        total_oi = sum(c[3] for c in contracts)
        changes = [c[4] for c in contracts]
        total_change = sum(changes) if all(c is not None for c in changes) else None
        out.append(
            (
                day.isoformat(),
                symbol,
                inst_type,
                expiry,
                (dt.date.fromisoformat(expiry) - day).days,
                close,
                underlying,
                round((close - underlying) / underlying * 100.0, 4) if underlying else None,
                near_oi,
                near_change,
                total_oi,
                total_change,
                len(contracts),
                round((total_oi - near_oi) / total_oi * 100.0, 2) if total_oi else 0.0,
            )
        )
    return out


def save_fo_session(conn: sqlite3.Connection, day: dt.date, legs: list[tuple]):
    rows = fo_rows(day, legs)
    stocks = sum(row[2] == "STF" for row in rows)
    with conn:
        conn.execute("DELETE FROM fo_futures WHERE trade_date=?", (day.isoformat(),))
        conn.executemany("INSERT INTO fo_futures VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        conn.execute(
            "INSERT OR REPLACE INTO fo_sessions VALUES(?,?,?,?,1)",
            (day.isoformat(), len(rows), stocks, time.time()),
        )
    return len(rows)


# --- Corporate Actions ---

_BONUS = re.compile(r"bonus\s*(\d+)\s*:\s*(\d+)", re.I)
_FACE = re.compile(r"from\s*(?:rs|re)?\.?\s*([\d.]+).*?to\s*(?:rs|re)?\.?\s*([\d.]+)", re.I)
_RUPEES = re.compile(r"(?:rs|re|inr)\.?\s*([\d]+(?:\.\d+)?)", re.I)


def classify_action(subject: str) -> dict:
    """Kind and numbers of one NSE corporate-action subject.

    kind: split, consolidation, bonus, demerger, rights, special_dividend, dividend, distribution
    (InvIT/REIT payout), capital_reduction, buyback, meeting or other. Bonus "a:b" gives a new shares
    for b held; a split or consolidation gives the face value from and to; a dividend gives the rupees
    per share (summed when the subject lists several); a distribution gives its total per unit.
    """
    text = " ".join(subject.split())
    low = text.lower()
    info = {
        "kind": "other",
        "ratio_new": None,
        "ratio_old": None,
        "face_from": None,
        "face_to": None,
        "amount": None,
    }
    face = _FACE.search(text)
    if ("split" in low or "sub-division" in low or "consolidation" in low) and face:
        info.update(
            kind="consolidation" if "consolidation" in low else "split",
            face_from=float(face.group(1)),
            face_to=float(face.group(2)),
        )
    elif _BONUS.search(text):
        bonus = _BONUS.search(text)
        info.update(kind="bonus", ratio_new=int(bonus.group(1)), ratio_old=int(bonus.group(2)))
    elif "demerg" in low or "arrangement" in low:
        info["kind"] = "demerger"
    elif "rights" in low:
        info["kind"] = "rights"
    elif "dividend" in low:
        info["kind"] = "special_dividend" if "special" in low else "dividend"
    elif low.startswith("distribution"):
        info["kind"] = "distribution"
    elif "capital reduction" in low:
        info["kind"] = "capital_reduction"
    elif "buy back" in low or "buyback" in low:
        info["kind"] = "buyback"
    elif "general meeting" in low:
        info["kind"] = "meeting"
    amounts = [float(a) for a in _RUPEES.findall(text)]
    if info["kind"] in ("dividend", "special_dividend") and amounts:
        info["amount"] = round(sum(amounts), 4)
    elif info["kind"] == "distribution" and amounts:
        info["amount"] = amounts[0]  # the total; the rest of the subject splits it into parts
    return info


def fetch_corporate_actions(first: dt.date, last: dt.date) -> list[dict]:
    """NSE's corporate actions with an ex-date from `first` to `last`; raises on any bad answer."""
    session = requests.Session()
    session.headers.update({**UA, "Accept": "application/json"})
    response = session.get(
        CORP_ACTIONS.format(first.strftime("%d-%m-%Y"), last.strftime("%d-%m-%Y")), timeout=30
    )
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, list):
        raise ValueError("NSE corporate actions answer is not a list")
    return payload


def corporate_action_rows(items: list[dict]) -> list[tuple]:
    rows = {}
    for item in items:
        if not isinstance(item, dict):
            raise ValueError("NSE corporate action entry is not an object")
        symbol = str(item.get("symbol") or "").strip().upper()
        ex_date = parse_trade_date(str(item.get("exDate") or ""))
        subject = str(item.get("subject") or "").strip()  # as NSE wrote it, double spaces included
        if not symbol or not ex_date or not subject:
            continue  # NSE lists actions without an ex-date (meetings); they adjust nothing
        info = classify_action(subject)
        record = parse_trade_date(str(item.get("recDate") or ""))
        rows[(ex_date, symbol, subject)] = (
            ex_date,
            symbol,
            subject,
            str(item.get("series") or "").strip().upper() or None,
            info["kind"],
            info["ratio_new"],
            info["ratio_old"],
            info["face_from"],
            info["face_to"],
            info["amount"],
            record,
            str(item.get("comp") or "").strip() or None,
            str(item.get("isin") or "").strip() or None,
        )
    return list(rows.values())


def month_start(day: dt.date) -> dt.date:
    return day.replace(day=1)


def next_month(day: dt.date) -> dt.date:
    return (day.replace(day=28) + dt.timedelta(days=4)).replace(day=1)


def sync_corporate_actions(conn: sqlite3.Connection, today: dt.date) -> int:
    """Read every month from the first stored cash session to next month once, and the recent months
    on every run; return the number of actions stored. Raises when NSE cannot be read."""
    first = conn.execute("SELECT MIN(trade_date) FROM eod_sessions").fetchone()[0]
    start = month_start(dt.date.fromisoformat(first) if first else today)
    synced = {row[0] for row in conn.execute("SELECT month FROM corp_action_months")}
    refresh_from = month_start(today)
    for _ in range(CORP_ACTION_REFRESH_MONTHS - 1):
        refresh_from = month_start(refresh_from - dt.timedelta(days=1))
    stored = 0
    month = start
    stop = next_month(month_start(today))
    while month <= stop:
        key = month.strftime("%Y-%m")
        if key not in synced or month >= refresh_from:
            last = next_month(month) - dt.timedelta(days=1)
            rows = corporate_action_rows(fetch_corporate_actions(month, last))
            with conn:
                conn.execute(
                    "DELETE FROM corp_actions WHERE ex_date>=? AND ex_date<=?",
                    (month.isoformat(), last.isoformat()),
                )
                conn.executemany("INSERT INTO corp_actions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
                conn.execute("INSERT OR REPLACE INTO corp_action_months VALUES(?,?)", (key, time.time()))
            stored += len(rows)
            time.sleep(1)
        month = next_month(month)
    return stored


# --- Sync ---


def holidays() -> set[str]:
    """ISO dates in data/nse_holidays.txt, one per line with `#` comments allowed (the recorders' list)."""
    return nse_calendar.read_dates(DATA / nse_calendar.HOLIDAYS_FILE)


def special_sessions() -> set[str]:
    """ISO dates in data/nse_special_sessions.txt: weekends or holidays on which NSE opens."""
    return nse_calendar.read_dates(DATA / nse_calendar.SPECIAL_SESSIONS_FILE)


def probe_session(conn: sqlite3.Connection, day: dt.date, record_absence: bool) -> list[tuple]:
    """Look once for a session on a weekend or holiday (Muhurat, budget day, DR test); return its rows.

    Only MIN_EQ_ROWS applies, because a short special session lists fewer symbols than its
    neighbours. A day found without a session is remembered when `record_absence` is set (the day is
    over), so it is not asked again.
    """
    rows = fetch(day, probe=True)
    if not rows and record_absence:
        with conn:
            conn.execute(
                "INSERT OR REPLACE INTO eod_non_sessions VALUES(?,?)", (day.isoformat(), time.time())
            )
    return rows


def clock_time(value: str, name: str) -> dt.time:
    """`value` ("20:00", "8:00") as a time of day; RuntimeError naming the setting otherwise."""
    try:
        hours, minutes = (int(part) for part in value.strip().split(":"))
        return dt.time(hours, minutes)
    except (ValueError, TypeError) as exc:
        raise RuntimeError(f"{name} must be HH:MM; got {value!r}") from exc


def _complete(conn: sqlite3.Connection, table: str, rows_table: str) -> set[str]:
    """Dates whose session record is complete and whose stored rows match its count."""
    minimum = "AND s.eq_rows>=?" if table == "eod_sessions" else "AND s.stock_futures>=?"
    floor = MIN_EQ_ROWS if table == "eod_sessions" else MIN_FO_STOCKS
    return {
        row[0]
        for row in conn.execute(
            f"SELECT s.trade_date FROM {table} s WHERE s.complete=1 {minimum} AND s.row_count="
            f"(SELECT COUNT(*) FROM {rows_table} e WHERE e.trade_date=s.trade_date)",
            (floor,),
        )
    }


def _adjacent_minimum(conn: sqlite3.Connection, iso: str) -> tuple[int, int] | None:
    """90% of the EQ rows and 90% of the EQ+BE rows of the nearest verified session (the next later one,
    or for the newest day the latest earlier one); a day must reach one of them.

    A truncated download, cut off part-way through the alphabet, is short in both. Real changes move only
    one: NSE moved about 196 securities from BE to EQ overnight on 2020-08-18 (EQ +13%, total -1%), and
    listed no BE rows at all on 2022-03-07 (total -11%, EQ the same)."""
    query = (
        "SELECT eq_rows, row_count FROM eod_sessions WHERE complete=1 AND trade_date{}? "
        "ORDER BY trade_date {} LIMIT 1"
    )
    row = (
        conn.execute(query.format(">", "ASC"), (iso,)).fetchone()
        or conn.execute(query.format("<", "DESC"), (iso,)).fetchone()
    )
    return (int(row[0] * 0.90), int(row[1] * 0.90)) if row else None


def sync(sessions_needed: int = 21, corporate_actions: bool = True) -> int:
    """Fill in the latest `sessions_needed` trading sessions and return the number of verified ones.

    For every session the cash bhavcopy and the F&O futures are needed; a stored one is verified only
    when its session record is complete and its row count equals the rows actually stored, and any
    other is downloaded again. Corporate actions are synced after the sessions. Raises RuntimeError when
    a day fails, corporate actions cannot be read, fewer sessions are verified than needed, or the
    newest one is more than 5 days old, so the systemd unit fails and its OnFailure Telegram alert is
    sent. Today's files count as missing only from TODAY_DEADLINE on.
    """
    deadline = clock_time(TODAY_DEADLINE, "EOD_TODAY_DEADLINE")
    raw_retry = os.getenv("EOD_RETRY_SEC", "30")
    try:
        retry_seconds = float(raw_retry)
    except ValueError:
        retry_seconds = math.nan
    if not math.isfinite(retry_seconds) or retry_seconds < 0:
        raise RuntimeError(f"EOD_RETRY_SEC must be 0 or more seconds; got {raw_retry!r}")
    if MIN_EQ_ROWS < 1 or MIN_FO_STOCKS < 1:
        raise RuntimeError("EOD_MIN_EQ_ROWS and EOD_MIN_FO_STOCKS must be at least 1")
    conn = connect()
    started = dt.datetime.now(IST)
    today = started.date()
    # Compared as times, so "8:00" and "08:00" mean the same.
    before_deadline = started.time() < deadline
    official_holidays = holidays()
    listed_sessions = special_sessions()
    saved = 0
    failures: list[str] = []
    try:
        cash_done = _complete(conn, "eod_sessions", "eod_bhavcopy")
        fo_done = _complete(conn, "fo_sessions", "fo_futures")
        checked = {row[0] for row in conn.execute("SELECT trade_date FROM eod_non_sessions")}
        seen: set[str] = set()
        day = today
        # Walk back one calendar day at a time; the bound leaves room for weekends and holidays.
        for _ in range(walk_days(sessions_needed)):
            if len(seen) >= sessions_needed:
                break
            iso = day.isoformat()
            regular = iso in listed_sessions or (day.weekday() < 5 and iso not in official_holidays)
            pending_today = day == today and before_deadline
            if not regular and iso not in cash_done and iso not in checked:
                # A weekend or holiday: NSE sometimes opens (Muhurat, a budget Saturday). Asked once; an
                # error here is retried on the next run instead of failing this one.
                try:
                    rows = probe_session(conn, day, record_absence=day < today or not before_deadline)
                    if rows:
                        save_session(conn, day, rows)
                        cash_done.add(iso)
                        saved += len(rows)
                        print(f"[EOD] {iso} special session saved {len(rows)} NSE cash rows")
                except Exception as exc:
                    print(f"[EOD] {iso} special-session check failed ({exc}); checked again next run")
                time.sleep(1)
            elif regular and iso not in cash_done:
                try:
                    rows = fetch(day, _adjacent_minimum(conn, iso))
                    # Today's file may be published late; try twice more before reporting it missing.
                    if not rows and day == today:
                        for attempt in range(2):
                            print(f"[EOD] today missing; retry {attempt + 1}/2 in {retry_seconds:.0f}s")
                            time.sleep(retry_seconds)
                            rows = fetch(day, _adjacent_minimum(conn, iso))
                            if rows:
                                break
                    if rows:
                        save_session(conn, day, rows)
                        cash_done.add(iso)
                        saved += len(rows)
                        print(f"[EOD] {iso} saved {len(rows)} NSE cash rows (EQ and BE)")
                    elif pending_today:
                        print(f"[EOD] {iso} not published yet; a run after {TODAY_DEADLINE} IST must find it")
                    else:
                        failures.append(
                            f"{iso} bhavcopy missing; add the date to "
                            f"{DATA / 'nse_holidays.txt'} only if it was an official holiday"
                        )
                except Exception as exc:
                    failures.append(f"{iso}: {exc}")
                    print(f"[EOD] {iso} FAILED: {exc}")
                # One second between downloads keeps the load on the NSE archive low.
                time.sleep(1)
            if iso not in cash_done:
                day -= dt.timedelta(days=1)
                continue
            seen.add(iso)
            if iso not in fo_done:
                # Every cash session has an F&O session; its futures are the F&O list of that day.
                try:
                    legs = fetch_fo(day, probe=not regular)
                    if legs:
                        count = save_fo_session(conn, day, legs)
                        fo_done.add(iso)
                        print(f"[EOD] {iso} saved {count} NSE futures")
                    elif pending_today:
                        print(
                            f"[EOD] {iso} F&O not published yet; a run after {TODAY_DEADLINE} IST must find it"
                        )
                    else:
                        failures.append(f"{iso} F&O bhavcopy missing")
                except Exception as exc:
                    failures.append(f"{iso} F&O: {exc}")
                    print(f"[EOD] {iso} F&O FAILED: {exc}")
                time.sleep(1)
            day -= dt.timedelta(days=1)

        if corporate_actions:
            try:
                count = sync_corporate_actions(conn, today)
                print(f"[EOD] corporate actions: {count} stored for the refreshed months")
            except Exception as exc:
                failures.append(f"corporate actions: {exc}")
                print(f"[EOD] corporate actions FAILED: {exc}")

        dates = [
            row[0]
            for row in conn.execute(
                "SELECT s.trade_date FROM eod_sessions s WHERE s.complete=1 "
                "AND s.eq_rows>=? AND s.row_count="
                "(SELECT COUNT(*) FROM eod_bhavcopy e WHERE e.trade_date=s.trade_date) "
                "ORDER BY s.trade_date DESC LIMIT ?",
                (MIN_EQ_ROWS, sessions_needed),
            )
        ]
        latest = dates[0] if dates else None
        age = (today - dt.date.fromisoformat(latest)).days if latest else 9999
        print(
            f"[EOD] new cash rows {saved} | sessions {len(dates)}/{sessions_needed} "
            f"| latest {latest or '-'} | age {age}d"
        )
        if failures:
            preview = "; ".join(failures[:5])
            raise RuntimeError(f"EOD verification failed for {len(failures)} item(s): {preview}")
        if len(dates) < sessions_needed:
            raise RuntimeError(f"only {len(dates)} complete EOD sessions available; need {sessions_needed}")
        if age > 5:
            raise RuntimeError(f"EOD stale: latest session is {age} days old")
        return len(dates)
    finally:
        conn.close()


def walk_days(sessions_needed: int) -> int:
    """Calendar days sync() walks back at most to find `sessions_needed` sessions."""
    return max(45, sessions_needed * 2 + 15)


def refresh_calendar(sessions_needed: int = 21) -> None:
    """Add NSE's published holidays of every year sync() may read to data/nse_holidays.txt, so a past
    holiday is never taken for a missing bhavcopy; a failure keeps the current list."""
    first_year = (dt.datetime.now(IST).date() - dt.timedelta(days=walk_days(sessions_needed))).year
    print(f"[EOD] NSE holiday list: {first_year} to this year")
    try:
        added = nse_calendar.refresh_holidays(DATA, first_year)
        if added:
            print(
                f"[EOD] {len(added)} NSE holidays added to {DATA / nse_calendar.HOLIDAYS_FILE}: "
                f"{', '.join(added)}"
            )
    except Exception as exc:
        print(f"[EOD] NSE holiday list not refreshed ({type(exc).__name__}: {exc}); using the current list")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sessions", type=int, default=21)
    parser.add_argument("--no-calendar", action="store_true", help="do not refresh the NSE holiday list")
    args = parser.parse_args()
    if not args.no_calendar:
        refresh_calendar(args.sessions)
    try:
        sync(args.sessions)
    finally:
        # The extras (ban list, FII/DII, deals, MWPL, participants, options) run even when the sync
        # fails, because the latest-day-only files are gone the next day. Their own failures are
        # printed and never fail this run.
        if os.getenv("EOD_EXTRAS", "1") != "0":
            try:
                import eod_extras

                eod_extras.run()
            except Exception as exc:  # noqa: BLE001
                print(f"[EOD+] extras FAILED: {type(exc).__name__}: {exc}")


if __name__ == "__main__":
    main()
