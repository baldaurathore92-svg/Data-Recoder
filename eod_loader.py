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

After the sync, even a failed one, the extras are added to the same database (EOD_EXTRAS=0: off):

- fo_ban: securities in the F&O ban for the next trade date (fo_secban.csv).
- fo_mwpl: market-wide position limit, open interest and "No Fresh Positions" per F&O stock
  (combineoi_DDMMYYYY.zip).
- fo_participant: open interest and volume in contracts by Client, DII, FII, Pro and TOTAL
  (fao_participant_oi/vol_DDMMYYYY.csv).
- fii_dii: FII/FPI and DII cash-market buy, sell and net in rupees crore (NSE API).
- deals: bulk and block deals (bulk.csv, block.csv).
- fo_options: every index and stock option with open interest or volume from the UDiFF F&O bhavcopy,
  with an implied volatility (Black-Scholes); fo_pcr: put/call ratios of OI and volume per
  underlying and expiry, with the at-the-money strike and its IV.
- index_constituents: the Nifty 200 members with their industry (sector), first and last seen.

The ban list, FII/DII and the deals are published for the latest day only: a night without a run loses
that day. The dated files (MWPL, participants, options) are filled for the latest EOD_EXTRAS_SESSIONS
F&O sessions (default 5). Each extra is independent: a failure is printed, the others still run and
the EOD run does not fail for it; a malformed file is skipped whole.
Only the extras: `python3 eod_loader.py --extras-only [--extras-sessions N]` (exit 1 if one failed).
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import functools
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
    conn.executescript(SCHEMA + EXTRAS_SCHEMA + DAILY_SCHEMA + MACRO_SCHEMA)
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


# --- EOD extras: F&O ban, MWPL, participants, FII/DII, deals, options, index lists ---

BAN = "https://nsearchives.nseindia.com/content/fo/fo_secban.csv"
MWPL = "https://nsearchives.nseindia.com/archives/nsccl/mwpl/combineoi_{:%d%m%Y}.zip"
PARTICIPANT = "https://nsearchives.nseindia.com/content/nsccl/fao_participant_{kind}_{day:%d%m%Y}.csv"
FII_DII = "https://www.nseindia.com/api/fiidiiTradeReact"
DEALS = "https://nsearchives.nseindia.com/content/equities/{kind}.csv"
INDEX_LIST = "https://nsearchives.nseindia.com/content/indices/ind_{name}list.csv"
# Risk-free rate for the implied volatility: about the 91-day T-bill yield.
RISK_FREE = float(os.getenv("EOD_RISK_FREE", "0.065"))
# all: index and stock options; index: index options only; off: no option bhavcopy.
OPTIONS = os.getenv("EOD_OPTIONS", "all").strip().lower()
INDEX_LISTS = [x.strip().lower() for x in os.getenv("EOD_INDEX_LISTS", "nifty200").split(",") if x.strip()]
PARTICIPANT_COLUMNS = {
    "Future Index Long": "fut_idx_long",
    "Future Index Short": "fut_idx_short",
    "Future Stock Long": "fut_stk_long",
    "Future Stock Short": "fut_stk_short",
    "Option Index Call Long": "opt_idx_call_long",
    "Option Index Put Long": "opt_idx_put_long",
    "Option Index Call Short": "opt_idx_call_short",
    "Option Index Put Short": "opt_idx_put_short",
    "Option Stock Call Long": "opt_stk_call_long",
    "Option Stock Put Long": "opt_stk_put_long",
    "Option Stock Call Short": "opt_stk_call_short",
    "Option Stock Put Short": "opt_stk_put_short",
    "Total Long Contracts": "total_long",
    "Total Short Contracts": "total_short",
}
PARTICIPANT_TYPES = ("Client", "DII", "FII", "Pro", "TOTAL")
EXTRAS_SCHEMA = """
CREATE TABLE IF NOT EXISTS fo_ban(
    ban_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    PRIMARY KEY(ban_date, symbol)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS fo_mwpl(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    isin TEXT,
    mwpl INTEGER NOT NULL,
    oi INTEGER NOT NULL,
    fut_eq_oi REAL NOT NULL,
    used_pct REAL NOT NULL,
    next_day_limit INTEGER,
    no_fresh INTEGER NOT NULL,
    PRIMARY KEY(trade_date, symbol)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS fo_participant(
    trade_date TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('oi','vol')),
    client_type TEXT NOT NULL,
    fut_idx_long INTEGER, fut_idx_short INTEGER, fut_stk_long INTEGER, fut_stk_short INTEGER,
    opt_idx_call_long INTEGER, opt_idx_put_long INTEGER, opt_idx_call_short INTEGER, opt_idx_put_short INTEGER,
    opt_stk_call_long INTEGER, opt_stk_put_long INTEGER, opt_stk_call_short INTEGER, opt_stk_put_short INTEGER,
    total_long INTEGER, total_short INTEGER,
    PRIMARY KEY(trade_date, kind, client_type)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS fii_dii(
    trade_date TEXT NOT NULL,
    category TEXT NOT NULL,
    buy_cr REAL,
    sell_cr REAL,
    net_cr REAL,
    PRIMARY KEY(trade_date, category)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS deals(
    trade_date TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('bulk','block')),
    seq INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    security_name TEXT,
    client TEXT,
    side TEXT,
    qty INTEGER,
    price REAL,
    remarks TEXT,
    PRIMARY KEY(trade_date, kind, seq)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_deals_symbol ON deals(symbol, trade_date);
CREATE TABLE IF NOT EXISTS fo_options(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    inst_type TEXT NOT NULL,
    expiry TEXT NOT NULL,
    strike REAL NOT NULL,
    opt_type TEXT NOT NULL,
    open REAL, high REAL, low REAL, close REAL, settle REAL,
    underlying REAL,
    oi INTEGER, oi_change INTEGER,
    volume INTEGER,
    turnover REAL,
    trades INTEGER,
    iv REAL,
    PRIMARY KEY(trade_date, symbol, expiry, strike, opt_type)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS fo_pcr(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    expiry TEXT NOT NULL,
    call_oi INTEGER NOT NULL, put_oi INTEGER NOT NULL, pcr_oi REAL,
    call_vol INTEGER NOT NULL, put_vol INTEGER NOT NULL, pcr_vol REAL,
    underlying REAL,
    atm_strike REAL,
    atm_iv REAL,
    PRIMARY KEY(trade_date, symbol, expiry)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS index_constituents(
    index_name TEXT NOT NULL,
    symbol TEXT NOT NULL,
    company TEXT,
    industry TEXT,
    isin TEXT,
    first_seen TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    PRIMARY KEY(index_name, symbol)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS extras_sessions(
    dataset TEXT NOT NULL,
    trade_date TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    fetched_ts REAL NOT NULL,
    PRIMARY KEY(dataset, trade_date)
) WITHOUT ROWID;
"""


def _text(response: requests.Response) -> str:
    return response.content.decode("utf-8-sig", "replace")


def _mark(conn, dataset: str, iso: str, count: int) -> None:
    conn.execute("INSERT OR REPLACE INTO extras_sessions VALUES(?,?,?,?)", (dataset, iso, count, time.time()))


# --- Implied volatility ---


def _ncdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def bs_price(spot: float, strike: float, years: float, sigma: float, rate: float, call: bool) -> float:
    d1 = (math.log(spot / strike) + (rate + 0.5 * sigma * sigma) * years) / (sigma * math.sqrt(years))
    d2 = d1 - sigma * math.sqrt(years)
    disc = strike * math.exp(-rate * years)
    if call:
        return spot * _ncdf(d1) - disc * _ncdf(d2)
    return disc * _ncdf(-d2) - spot * _ncdf(-d1)


def implied_vol(price, spot, strike, years, call: bool, rate: float = RISK_FREE) -> float | None:
    """Black-Scholes volatility (European, no dividends) that gives `price`, by bisection in 0.1%..500%.

    None when an input is missing, the option has expired (`years` <= 0), or the price is below its
    discounted intrinsic value or above its upper bound: no volatility explains it.
    """
    if not all(v is not None and math.isfinite(v) and v > 0 for v in (price, spot, strike, years)):
        return None
    disc = strike * math.exp(-rate * years)
    low_bound = max(0.0, spot - disc) if call else max(0.0, disc - spot)
    high_bound = spot if call else disc
    if price <= low_bound or price >= high_bound:
        return None
    lo, hi = 0.001, 5.0
    if bs_price(spot, strike, years, hi, rate, call) < price:
        return None
    for _ in range(60):
        mid = 0.5 * (lo + hi)
        if bs_price(spot, strike, years, mid, rate, call) < price:
            lo = mid
        else:
            hi = mid
    return round(0.5 * (lo + hi), 6)


# --- F&O ban ---

_BAN_DATE = re.compile(r"trade date\s+(\d{2}-[A-Za-z]{3}-\d{4})", re.I)


def parse_ban(text: str) -> tuple[str, list[str]]:
    """(ban date, symbols) from fo_secban.csv: a title "Securities in Ban For Trade Date 04-JAN-2027:"
    and then "1,SAIL" lines; no lines means no security is banned."""
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    found = _BAN_DATE.search(lines[0]) if lines else None
    iso = parse_trade_date(found.group(1)) if found else None
    if not iso:
        raise ValueError(f"F&O ban list has no trade date: {lines[:1]}")
    symbols = []
    for line in lines[1:]:
        parts = [p.strip() for p in line.split(",")]
        if len(parts) != 2 or not parts[0].isdigit() or not re.fullmatch(r"[A-Z0-9&-]{1,20}", parts[1].upper()):
            raise ValueError(f"F&O ban list line unreadable: {line!r}")
        symbols.append(parts[1].upper())
    return iso, sorted(set(symbols))


def sync_ban(conn) -> str:
    response = get(BAN)
    response.raise_for_status()
    iso, symbols = parse_ban(_text(response))
    with conn:
        conn.execute("DELETE FROM fo_ban WHERE ban_date=?", (iso,))
        conn.executemany("INSERT INTO fo_ban VALUES(?,?)", [(iso, s) for s in symbols])
        _mark(conn, "fo_ban", iso, len(symbols))
    return f"{iso}: {', '.join(symbols) or 'none'}"


# --- MWPL ---


def parse_mwpl(text: str, day: dt.date) -> list[tuple]:
    rows = []
    for item in read_csv(text):
        iso = parse_trade_date(item.get("Date", ""))
        symbol = (item.get("NSE Symbol") or "").upper()
        mwpl, oi = number(item.get("MWPL"), int), number(item.get("Open Interest"), int)
        fut_eq = number(item.get("Future Equivalent Open Interest"))
        if iso != day.isoformat() or not symbol or not mwpl or mwpl <= 0 or oi is None or fut_eq is None:
            raise ValueError(f"MWPL row unreadable for {day}: {item}")
        limit_text = item.get("Limit for Next Day", "")
        no_fresh = int("no fresh" in limit_text.lower())
        limit = None if no_fresh else number(limit_text, int)
        rows.append((iso, symbol, item.get("ISIN") or None, mwpl, oi, fut_eq, round(fut_eq / mwpl * 100, 3), limit, no_fresh))
    if not rows:
        raise ValueError(f"MWPL file for {day} is empty")
    return rows


def sync_mwpl(conn, day: dt.date) -> int | str:
    response = get(MWPL.format(day))
    if response.status_code == 404:
        return "not published yet"
    response.raise_for_status()
    try:
        with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
            name = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
            text = archive.read(name).decode("utf-8-sig", "replace")
    except (zipfile.BadZipFile, StopIteration) as exc:
        raise ValueError(f"MWPL zip for {day} has no CSV") from exc
    rows = parse_mwpl(text, day)
    with conn:
        conn.execute("DELETE FROM fo_mwpl WHERE trade_date=?", (day.isoformat(),))
        conn.executemany("INSERT INTO fo_mwpl VALUES(?,?,?,?,?,?,?,?,?)", rows)
        _mark(conn, "fo_mwpl", day.isoformat(), len(rows))
    return len(rows)


# --- Participant-wise OI and volume ---

_AS_ON = re.compile(r"as on\s+([A-Za-z]{3} \d{1,2}, \d{4})", re.I)


def parse_participant(text: str, day: dt.date, kind: str) -> list[tuple]:
    lines = text.splitlines()
    found = _AS_ON.search(lines[0]) if lines else None
    stamp = dt.datetime.strptime(found.group(1).title(), "%b %d, %Y").date() if found else None
    if stamp != day:
        raise ValueError(f"participant {kind} file for {day} is dated {stamp}")
    rows = []
    for item in read_csv("\n".join(lines[1:])):
        client = item.get("Client Type", "")
        if client not in PARTICIPANT_TYPES:
            continue
        values = [number(item.get(col), int) for col in PARTICIPANT_COLUMNS]
        if any(v is None or v < 0 for v in values):
            raise ValueError(f"participant {kind} row unreadable for {day}: {item}")
        rows.append((day.isoformat(), kind, client, *values))
    if {r[2] for r in rows} != set(PARTICIPANT_TYPES):
        raise ValueError(f"participant {kind} file for {day} lacks a client type: {[r[2] for r in rows]}")
    return rows


def sync_participant(conn, day: dt.date) -> int | str:
    rows = []
    for kind in ("oi", "vol"):
        response = get(PARTICIPANT.format(kind=kind, day=day))
        if response.status_code == 404:
            return "not published yet"
        response.raise_for_status()
        rows += parse_participant(_text(response), day, kind)
    with conn:
        conn.execute("DELETE FROM fo_participant WHERE trade_date=?", (day.isoformat(),))
        conn.executemany(f"INSERT INTO fo_participant VALUES({','.join('?' * 17)})", rows)
        _mark(conn, "fo_participant", day.isoformat(), len(rows))
    return len(rows)


# --- FII / DII cash ---


def parse_fii_dii(items) -> list[tuple]:
    rows = []
    for item in items if isinstance(items, list) else []:
        iso = parse_trade_date(str(item.get("date", "")))
        category = str(item.get("category", "")).strip()
        if not iso or not category:
            raise ValueError(f"FII/DII item unreadable: {item}")
        rows.append((iso, category, number(item.get("buyValue")), number(item.get("sellValue")), number(item.get("netValue"))))
    if not rows:
        raise ValueError(f"FII/DII answer has no rows: {str(items)[:200]}")
    return rows


def sync_fii_dii(conn) -> str:
    session = requests.Session()
    session.headers.update({**UA, "Accept": "application/json"})
    response = session.get(FII_DII, timeout=30)
    response.raise_for_status()
    rows = parse_fii_dii(response.json())
    with conn:
        conn.executemany("INSERT OR REPLACE INTO fii_dii VALUES(?,?,?,?,?)", rows)
        for iso in {r[0] for r in rows}:
            _mark(conn, "fii_dii", iso, sum(r[0] == iso for r in rows))
    return "; ".join(f"{r[0]} {r[1]} net {r[4]:+,.0f} cr" for r in rows if r[4] is not None)


# --- Bulk and block deals ---


def parse_deals(text: str, kind: str) -> dict[str, list[tuple]]:
    """{trade date: rows} of bulk.csv or block.csv; a file with only its header has no deals."""
    out: dict[str, list[tuple]] = {}
    for item in read_csv(text):
        iso = parse_trade_date(item.get("Date", ""))
        symbol = (item.get("Symbol") or "").upper()
        qty = number(item.get("Quantity Traded"), int)
        price = number(item.get("Trade Price / Wght. Avg. Price"))
        if not iso or not symbol or qty is None or price is None:
            raise ValueError(f"{kind} deal row unreadable: {item}")
        remarks = item.get("Remarks") or None
        rows = out.setdefault(iso, [])
        rows.append((iso, kind, len(rows), symbol, item.get("Security Name") or None, item.get("Client Name") or None,
                     (item.get("Buy/Sell") or "").upper() or None, qty, price, None if remarks == "-" else remarks))
    return out


def sync_deals(conn) -> str:
    done = []
    for kind in ("bulk", "block"):
        response = get(DEALS.format(kind=kind))
        response.raise_for_status()
        by_day = parse_deals(_text(response), kind)
        with conn:
            for iso, rows in by_day.items():
                conn.execute("DELETE FROM deals WHERE trade_date=? AND kind=?", (iso, kind))
                conn.executemany("INSERT INTO deals VALUES(?,?,?,?,?,?,?,?,?,?)", rows)
                _mark(conn, f"deals_{kind}", iso, len(rows))
        done.append(f"{kind} " + (", ".join(f"{d} {len(r)}" for d, r in sorted(by_day.items())) or "none"))
    return "; ".join(done)


# --- Option bhavcopy, IV and PCR ---


def parse_options(text: str, day: dt.date, kinds=("IDO", "STO")) -> list[tuple]:
    """fo_options rows of the UDiFF F&O bhavcopy for `day`; IV only for an option that traded."""
    raw = read_csv(text)
    need = {"TradDt", "FinInstrmTp", "TckrSymb", "XpryDt", "StrkPric", "OptnTp", "ClsPric", "OpnIntrst", "TtlTradgVol"}
    if not raw or not need.issubset(raw[0]):
        raise ValueError(f"unexpected F&O bhavcopy columns for {day}")
    iso = day.isoformat()
    rows = []
    for item in raw:
        if item["TradDt"][:10] != iso:
            raise ValueError(f"F&O bhavcopy for {day} has a row of {item['TradDt']}")
        kind = item["FinInstrmTp"].upper()
        if kind not in kinds:
            continue
        symbol, expiry, opt = item["TckrSymb"].upper(), item["XpryDt"][:10], item["OptnTp"].upper()
        strike = number(item["StrkPric"])
        try:
            years = (dt.date.fromisoformat(expiry) - day).days / 365.0
        except ValueError as exc:
            raise ValueError(f"option expiry {expiry!r} of {symbol} on {day} is not a date") from exc
        if not symbol or opt not in ("CE", "PE") or not strike or strike <= 0 or years < 0:
            raise ValueError(f"invalid option {symbol or '<blank>'} {strike} {opt} on {day}")
        close, spot = number(item["ClsPric"]), number(item.get("UndrlygPric"))
        volume = number(item["TtlTradgVol"], int) or 0
        rows.append((
            iso, symbol, kind, expiry, strike, opt,
            number(item.get("OpnPric")), number(item.get("HghPric")), number(item.get("LwPric")), close,
            number(item.get("SttlmPric")), spot,
            number(item["OpnIntrst"], int) or 0, number(item.get("ChngInOpnIntrst"), int),
            volume, number(item.get("TtlTrfVal")), number(item.get("TtlNbOfTxsExctd"), int),
            implied_vol(close, spot, strike, years, opt == "CE") if volume > 0 else None,
        ))
    return rows


def pcr_rows(rows: list[tuple]) -> list[tuple]:
    """fo_pcr rows: per underlying, one per expiry and one over all expiries (expiry '').

    The at-the-money strike is the listed strike closest to the underlying that has both a call and a
    put; its IV is the mean of their IVs (None if neither traded). The all-expiries row takes the
    nearest expiry's.
    """
    groups: dict[tuple[str, str], list[tuple]] = {}
    for r in rows:
        groups.setdefault((r[1], r[3]), []).append(r)
        groups.setdefault((r[1], ""), []).append(r)
    atm: dict[tuple[str, str], tuple] = {}
    out = []
    for (symbol, expiry), items in sorted(groups.items(), key=lambda kv: (kv[0][0], kv[0][1] == "", kv[0][1])):
        call_oi = sum(r[12] for r in items if r[5] == "CE")
        put_oi = sum(r[12] for r in items if r[5] == "PE")
        call_vol = sum(r[14] for r in items if r[5] == "CE")
        put_vol = sum(r[14] for r in items if r[5] == "PE")
        spot = next((r[11] for r in items if r[11]), None)
        if expiry:
            by_strike: dict[float, dict[str, tuple]] = {}
            for r in items:
                by_strike.setdefault(r[4], {})[r[5]] = r
            pairs = [k for k, v in by_strike.items() if "CE" in v and "PE" in v]
            strike = min(pairs, key=lambda k: (abs(k - spot), k)) if pairs and spot else None
            ivs = [by_strike[strike][t][17] for t in ("CE", "PE") if strike is not None and by_strike[strike][t][17]]
            atm[(symbol, expiry)] = (strike, round(sum(ivs) / len(ivs), 6) if ivs else None)
            strike, iv = atm[(symbol, expiry)]
        else:
            nearest = min((e for s, e in atm if s == symbol), default=None)
            strike, iv = atm.get((symbol, nearest), (None, None))
        out.append((
            items[0][0], symbol, expiry, call_oi, put_oi, round(put_oi / call_oi, 4) if call_oi else None,
            call_vol, put_vol, round(put_vol / call_vol, 4) if call_vol else None, spot, strike, iv,
        ))
    return out


def sync_options(conn, day: dt.date) -> int | str | None:
    kinds = {"all": ("IDO", "STO"), "index": ("IDO",)}.get(OPTIONS)
    if kinds is None:
        return None
    response = get(FO_UDIFF.format(day))
    if response.status_code == 404:
        return "not published yet"
    response.raise_for_status()
    try:
        with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
            text = archive.read(archive.namelist()[0]).decode("utf-8-sig", "replace")
    except (zipfile.BadZipFile, IndexError) as exc:
        raise ValueError(f"F&O bhavcopy for {day} is not a readable zip") from exc
    rows = parse_options(text, day, kinds)
    pcr = pcr_rows(rows)
    # Only options with open interest or volume are stored; the PCR is over every listed option.
    kept = [r for r in rows if r[12] > 0 or r[14] > 0]
    # NSE's first file of the evening can lack the underlying prices (no IV, no ATM). The rows are stored
    # anyway, and the day is asked again on the next run until the prices are in.
    priced = sum(1 for r in kept if r[11])
    complete = bool(kept) and priced * 2 >= len(kept)
    with conn:
        conn.execute("DELETE FROM fo_options WHERE trade_date=?", (day.isoformat(),))
        conn.execute("DELETE FROM fo_pcr WHERE trade_date=?", (day.isoformat(),))
        conn.executemany(f"INSERT INTO fo_options VALUES({','.join('?' * 18)})", kept)
        conn.executemany(f"INSERT INTO fo_pcr VALUES({','.join('?' * 12)})", pcr)
        if complete:
            _mark(conn, "fo_options", day.isoformat(), len(kept))
    return len(kept) if complete else f"{len(kept)} stored, underlying prices not in NSE's file yet; asked again next run"


# --- Index constituents and sectors ---


def sync_constituents(conn, today: dt.date) -> str:
    done = []
    for name in INDEX_LISTS:
        if not re.fullmatch(r"[a-z0-9]{3,30}", name):
            raise ValueError(f"EOD_INDEX_LISTS: {name!r} is not an NSE index list name")
        response = get(INDEX_LIST.format(name=name))
        response.raise_for_status()
        items = read_csv(_text(response))
        rows = [(name, (i.get("Symbol") or "").upper(), i.get("Company Name") or None, i.get("Industry") or None,
                 i.get("ISIN Code") or None) for i in items]
        if len(rows) < 10 or any(not r[1] for r in rows):
            raise ValueError(f"{name} list unreadable ({len(rows)} rows)")
        iso = today.isoformat()
        with conn:
            conn.executemany(
                "INSERT INTO index_constituents VALUES(?,?,?,?,?,?,?) ON CONFLICT(index_name, symbol) DO UPDATE SET "
                "company=excluded.company, industry=excluded.industry, isin=excluded.isin, last_seen=excluded.last_seen",
                [(*r, iso, iso) for r in rows],
            )
        sectors = len({r[3] for r in rows if r[3]})
        done.append(f"{name} {len(rows)} symbols, {sectors} industries")
    return "; ".join(done)


# --- Run ---


# --- More NSE daily files: SLB, short selling, surveillance, 52-week, price bands, P/E, MTF ---

SLB_BHAV = "https://nsearchives.nseindia.com/archives/slbs/bhavcopy/SLBM_BC_{:%d%m%Y}.DAT"
SLB_OPEN = "https://nsearchives.nseindia.com/archives/slbs/open_pos/slb_openpos_{:%d%m%Y}.csv"
SHORT_SELLING = "https://nsearchives.nseindia.com/archives/equities/shortSelling/shortselling_{:%d%m%Y}.csv"
SURVEILLANCE = "https://nsearchives.nseindia.com/content/cm/REG_IND{:%d%m%y}.csv"
WEEK52 = "https://nsearchives.nseindia.com/content/CM_52_wk_High_low_{:%d%m%Y}.csv"
PRICE_BANDS = "https://nsearchives.nseindia.com/content/equities/sec_list_{:%d%m%Y}.csv"
PE_RATIO = "https://nsearchives.nseindia.com/content/equities/peDetail/PE_{:%d%m%y}.csv"
MTF = "https://nsearchives.nseindia.com/content/equities/mrg_trading_{:%d%m%y}.zip"
INDEX_CLOSE = "https://nsearchives.nseindia.com/content/indices/ind_close_all_{:%d%m%Y}.csv"
BOARD_MEETINGS = "https://www.nseindia.com/api/corporate-board-meetings?index=equities&from_date={:%d-%m-%Y}&to_date={:%d-%m-%Y}"
EVENT_CALENDAR = "https://www.nseindia.com/api/event-calendar?index=equities"
PLEDGE = "https://www.nseindia.com/api/corporate-pledgedata?index=equities"
EQUITY_LIST = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
PLEDGE_EVERY_DAYS = int(os.getenv("EOD_PLEDGE_EVERY_DAYS", "7"))
WEEK52_SERIES = ("EQ", "BE")
DAILY_SCHEMA = """
CREATE TABLE IF NOT EXISTS slb_bhav(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    series TEXT NOT NULL,
    expiry TEXT NOT NULL,
    prev_close REAL, open REAL, high REAL, low REAL, close REAL,
    qty INTEGER, value REAL,
    range_high REAL, range_low REAL,
    trades INTEGER,
    PRIMARY KEY(trade_date, symbol, series)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS slb_open_pos(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    series TEXT NOT NULL,
    expiry TEXT,
    open_qty INTEGER NOT NULL,
    PRIMARY KEY(trade_date, symbol, series)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS short_selling(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    qty INTEGER NOT NULL,
    PRIMARY KEY(trade_date, symbol)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS surveillance(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    series TEXT NOT NULL,
    measure TEXT NOT NULL,
    value TEXT NOT NULL,
    PRIMARY KEY(trade_date, symbol, series, measure)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS week52(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    series TEXT NOT NULL,
    high REAL, high_date TEXT,
    low REAL, low_date TEXT,
    PRIMARY KEY(trade_date, symbol, series)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS price_bands(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    series TEXT NOT NULL,
    band TEXT NOT NULL,
    PRIMARY KEY(trade_date, symbol, series)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pe_ratio(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    pe REAL,
    adjusted_pe REAL,
    PRIMARY KEY(trade_date, symbol)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS mtf(
    trade_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    qty INTEGER,
    amount_lakh REAL,
    PRIMARY KEY(trade_date, symbol)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS index_close(
    trade_date TEXT NOT NULL,
    index_name TEXT NOT NULL,
    open REAL, high REAL, low REAL, close REAL NOT NULL,
    change_pct REAL,
    volume INTEGER,
    turnover_cr REAL,
    pe REAL, pb REAL, div_yield REAL,
    PRIMARY KEY(trade_date, index_name)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS corp_calendar(
    symbol TEXT NOT NULL,
    event_date TEXT NOT NULL,
    purpose TEXT NOT NULL,
    description TEXT,
    first_seen TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    PRIMARY KEY(symbol, event_date, purpose)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_corp_calendar_date ON corp_calendar(event_date);
CREATE TABLE IF NOT EXISTS shareholding(
    shp_date TEXT NOT NULL,
    symbol TEXT NOT NULL,
    company TEXT,
    total_shares INTEGER,
    promoter_shares INTEGER,
    public_shares INTEGER,
    promoter_pct REAL,
    free_float_pct REAL,
    pledged_shares INTEGER,
    pledged_pct_total REAL,
    pledged_pct_promoter REAL,
    broadcast TEXT,
    fetched TEXT NOT NULL,
    PRIMARY KEY(shp_date, symbol)
) WITHOUT ROWID;
"""


def _dated_text(url: str) -> str | None:
    """Text of a dated NSE file (the first member of a zip); None when NSE has no file.

    NSE answers a missing file with 404, or with a redirect to its 404 page on another domain, which is
    not followed."""
    response = requests.get(url, headers=UA, timeout=30, allow_redirects=False)
    if response.status_code == 404 or 300 <= response.status_code < 400:
        return None
    response.raise_for_status()
    content = response.content
    if content[:4] == b"PK\x03\x04":
        try:
            with zipfile.ZipFile(io.BytesIO(content)) as archive:
                content = archive.read(archive.namelist()[0])
        except (zipfile.BadZipFile, IndexError) as exc:
            raise ValueError(f"{url} is not a readable zip") from exc
    if content.lstrip()[:15].lower().startswith(b"<!doctype html"):
        return None  # NSE answers some missing files with its HTML error page
    return content.decode("utf-8-sig", "replace")


def _replace_day(conn, table: str, dataset: str, iso: str, rows: list[tuple], date_col: str = "trade_date") -> int:
    with conn:
        conn.execute(f"DELETE FROM {table} WHERE {date_col}=?", (iso,))
        if rows:
            conn.executemany(f"INSERT OR REPLACE INTO {table} VALUES({','.join('?' * len(rows[0]))})", rows)
    return len(rows)


def parse_slb_bhav(text: str, day: dt.date) -> list[tuple]:
    """SLBM_BC rows: NSE publishes no header. The fields are name, symbol, series, expiry, a flag,
    previous close, open, high, low, close (lending fee in rupees per share), a blank, quantity, value,
    the day's price range (high, low: every trade lies inside it), trade date and number of trades."""
    rows = []
    for line in text.splitlines():
        if not line.strip():
            continue
        p = [x.strip() for x in line.split(",")]
        if len(p) != 17 or parse_trade_date(p[15]) != day.isoformat() or not p[1]:
            raise ValueError(f"SLB bhavcopy line unreadable for {day}: {line[:120]!r}")
        rows.append((day.isoformat(), p[1].upper(), p[2].upper(), parse_trade_date(p[3]) or p[3],
                     *(number(v) for v in p[5:10]), number(p[11], int), number(p[12]), number(p[13]), number(p[14]),
                     number(p[16], int)))
    return rows


def parse_slb_open(text: str, day: dt.date) -> list[tuple]:
    rows = []
    for item in read_csv(text):
        symbol, qty = (item.get("Security") or "").upper(), number(item.get("Outstanding Quantity at the end of the day"), int)
        if not symbol or qty is None:
            raise ValueError(f"SLB open position row unreadable for {day}: {item}")
        rows.append((day.isoformat(), symbol, (item.get("Series") or "").upper(), parse_trade_date(item.get("Exp Dt", "")), qty))
    return rows


def parse_short_selling(text: str) -> list[tuple]:
    """(trade date, symbol, quantity); the file of day D reports the trades of the previous day."""
    total: dict[tuple[str, str], int] = {}
    for item in read_csv(text):
        iso, symbol = parse_trade_date(item.get("Trade Date", "")), (item.get("Symbol Name") or "").upper()
        qty = number(item.get("Quantity"), int)
        if not iso or not symbol or qty is None:
            raise ValueError(f"short selling row unreadable: {item}")
        total[(iso, symbol)] = total.get((iso, symbol), 0) + qty
    return [(iso, symbol, qty) for (iso, symbol), qty in sorted(total.items())]


def parse_surveillance(text: str, day: dt.date) -> list[tuple]:
    """Only the measures that apply: NSE writes 100 (or nothing) for "not applicable"."""
    rows = []
    for item in read_csv(text):
        symbol, series = (item.get("Symbol") or "").upper(), (item.get("Series") or "").upper()
        if not symbol:
            continue
        for measure, value in item.items():
            if measure in ("ScripCode", "Symbol", "Series", "Nse Exclusive", "Status") or measure.startswith("Filler"):
                continue
            if value and value != "100":
                rows.append((day.isoformat(), symbol, series, measure, value))
    if not rows and "Symbol" not in text[:200]:
        raise ValueError(f"surveillance file for {day} has no Symbol column")
    return rows


def parse_week52(text: str, day: dt.date) -> list[tuple]:
    lines = text.splitlines()
    header = next((i for i, line in enumerate(lines[:10]) if line.replace('"', "").startswith("SYMBOL,")), None)
    effective = next((parse_trade_date(line.replace('"', "").split("for", 1)[1].strip()) for line in lines[:5]
                      if "Effective for" in line), None)
    if header is None or effective != day.isoformat():
        raise ValueError(f"52-week file for {day} has no header or is effective for {effective}")
    rows = []
    for item in read_csv("\n".join(lines[header:])):
        series = (item.get("SERIES") or "").upper()
        if series not in WEEK52_SERIES:
            continue
        high, low = number(item.get("Adjusted_52_Week_High")), number(item.get("Adjusted_52_Week_Low"))
        if high is None and low is None:
            continue
        rows.append((day.isoformat(), (item.get("SYMBOL") or "").upper(), series, high,
                     parse_trade_date(item.get("52_Week_High_Date", "")), low, parse_trade_date(item.get("52_Week_Low_DT", ""))))
    return rows


def parse_price_bands(text: str, day: dt.date) -> list[tuple]:
    return [(day.isoformat(), (i.get("Symbol") or "").upper(), (i.get("Series") or "").upper(), i.get("Band") or "")
            for i in read_csv(text) if i.get("Symbol") and i.get("Band")]


def parse_pe(text: str, day: dt.date) -> list[tuple]:
    return [(day.isoformat(), (i.get("SYMBOL") or "").upper(), number(i.get("SYMBOL P/E")), number(i.get("ADJUSTED P/E")))
            for i in read_csv(text) if i.get("SYMBOL")]


def parse_mtf(text: str, day: dt.date) -> list[tuple]:
    """Scrip-wise margin trading funding: the table after the "Symbol,Name,..." line."""
    lines = text.splitlines()
    stamp = re.search(r"Reporting date\s+(\d{2}-[A-Za-z]{3}-\d{4})", lines[0] if lines else "")
    if not stamp or parse_trade_date(stamp.group(1)) != day.isoformat():
        raise ValueError(f"MTF file for {day} reports {stamp.group(1) if stamp else 'no date'}")
    header = next((i for i, line in enumerate(lines) if line.startswith("Symbol,Name,")), None)
    if header is None:
        raise ValueError(f"MTF file for {day} has no scrip table")
    rows = []
    for item in csv.reader(lines[header + 1:]):
        if len(item) >= 4 and item[0].strip():
            rows.append((day.isoformat(), item[0].strip().upper(), number(item[2], int), number(item[3])))
    return rows


def parse_index_close(text: str, day: dt.date) -> list[tuple]:
    """Every NSE index of the day (NIFTY 50, NIFTY50 Equal Weight, sectors, India VIX ...); "-" is NULL."""
    rows = []
    for item in read_csv(text):
        name, close = item.get("Index Name") or "", number(item.get("Closing Index Value"))
        stamp = item.get("Index Date") or ""
        # DD-MM-YYYY; some older files (2023) write MM-DD-YYYY. Only the reading that gives `day` counts.
        iso = None
        for fmt in ("%d-%m-%Y", "%m-%d-%Y"):
            try:
                if dt.datetime.strptime(stamp, fmt).date() == day:
                    iso = day.isoformat()
                    break
            except ValueError:
                pass
        if not name or close is None or iso != day.isoformat():
            raise ValueError(f"index close row unreadable for {day}: {item}")
        rows.append((iso, name, number(item.get("Open Index Value")), number(item.get("High Index Value")),
                     number(item.get("Low Index Value")), close, number(item.get("Change(%)")), number(item.get("Volume"), int),
                     number(item.get("Turnover (Rs. Cr.)")), number(item.get("P/E")), number(item.get("P/B")),
                     number(item.get("Div Yield"))))
    if len(rows) < 20:
        raise ValueError(f"index close file for {day} has {len(rows)} indices")
    return rows


# Dataset, URL, parser, table. The parser gets (text, day); short selling reports the previous day.
DAILY_FILES = (
    ("slb_bhav", SLB_BHAV, parse_slb_bhav, "slb_bhav"),
    ("slb_open_pos", SLB_OPEN, parse_slb_open, "slb_open_pos"),
    ("short_selling", SHORT_SELLING, None, "short_selling"),
    ("surveillance", SURVEILLANCE, parse_surveillance, "surveillance"),
    ("week52", WEEK52, parse_week52, "week52"),
    ("price_bands", PRICE_BANDS, parse_price_bands, "price_bands"),
    ("pe_ratio", PE_RATIO, parse_pe, "pe_ratio"),
    ("mtf", MTF, parse_mtf, "mtf"),
    ("index_close", INDEX_CLOSE, parse_index_close, "index_close"),
)


def sync_daily_file(conn, dataset: str, url: str, parser, table: str, day: dt.date) -> int | str:
    text = _dated_text(url.format(day))
    if text is None:
        return "not published yet"
    iso = day.isoformat()
    if parser is None:  # short selling: stored under the trade dates inside the file
        rows = parse_short_selling(text)
        with conn:
            for trade_date in {r[0] for r in rows}:
                conn.execute("DELETE FROM short_selling WHERE trade_date=?", (trade_date,))
            conn.executemany("INSERT INTO short_selling VALUES(?,?,?)", rows)
            _mark(conn, dataset, iso, len(rows))
        return len(rows)
    rows = parser(text, day)
    count = _replace_day(conn, table, dataset, iso, rows)
    with conn:
        _mark(conn, dataset, iso, count)
    return count


def _api_json(url: str):
    session = requests.Session()
    session.headers.update({**UA, "Accept": "application/json"})
    response = session.get(url, timeout=60)
    response.raise_for_status()
    return response.json()


def sync_corp_calendar(conn, today: dt.date) -> str:
    """Upcoming board meetings (results, dividends, fund raising) for the next 90 days, from NSE's event
    calendar and its board-meeting list; an event seen again keeps its first_seen date."""
    items = []
    for item in _api_json(EVENT_CALENDAR) or []:
        items.append((item.get("symbol"), item.get("date"), item.get("purpose"), item.get("bm_desc")))
    for item in _api_json(BOARD_MEETINGS.format(today, today + dt.timedelta(days=90))) or []:
        items.append((item.get("bm_symbol"), item.get("bm_date"), item.get("bm_purpose"), item.get("bm_desc")))
    iso = today.isoformat()
    rows = {}
    for symbol, date, purpose, desc in items:
        event = parse_trade_date(date or "")
        if symbol and event and purpose:
            rows[(symbol.upper(), event, purpose.strip())] = (desc or "")[:500] or None
    if not rows:
        raise ValueError("NSE event calendar and board meetings are both empty")
    with conn:
        conn.executemany(
            "INSERT INTO corp_calendar VALUES(?,?,?,?,?,?) ON CONFLICT(symbol, event_date, purpose) DO UPDATE SET "
            "description=excluded.description, last_seen=excluded.last_seen",
            [(*key, desc, iso, iso) for key, desc in rows.items()],
        )
    results = sum("result" in k[2].lower() for k in rows)
    return f"{len(rows)} events ({results} results) {min(k[1] for k in rows)} to {max(k[1] for k in rows)}"


def _company_key(name: str) -> str:
    name = re.sub(r"[^a-z0-9]+", " ", (name or "").lower())
    name = re.sub(r"\b(limited|ltd|the)\b", " ", name)
    return " ".join(name.split())


def sync_shareholding(conn, today: dt.date) -> str | None:
    """Promoter holding, public holding (free float) and pledge of every company from NSE's pledge list,
    at most every EOD_PLEDGE_EVERY_DAYS days. NSE names companies only; symbols come from EQUITY_L.csv."""
    last = conn.execute("SELECT MAX(fetched) FROM shareholding").fetchone()[0]
    if last and (today - dt.date.fromisoformat(last)).days < PLEDGE_EVERY_DAYS:
        return None
    response = get(EQUITY_LIST)
    response.raise_for_status()
    by_name = {}
    for item in read_csv(_text(response)):
        if (item.get("SERIES") or "").upper() in ("EQ", "BE", "BZ", "SM", "ST"):
            by_name.setdefault(_company_key(item.get("NAME OF COMPANY", "")), item.get("SYMBOL", "").upper())
    data = (_api_json(PLEDGE) or {}).get("data") or []
    rows, unmapped = [], 0
    for item in data:
        symbol = by_name.get(_company_key(item.get("comName", "")))
        shp = parse_trade_date(item.get("shp") or "")
        if not symbol or not shp:
            unmapped += 1
            continue
        total, promoter = number(item.get("totIssuedShares"), int), number(item.get("totPromoterHolding"), int)
        public, pledged = number(item.get("totPublicHolding"), int), number(item.get("numSharesPledged"), int)
        rows.append((shp, symbol, item.get("comName"), total, promoter, public, number(item.get("percPromoterHolding")),
                     round(public / total * 100, 3) if total and public is not None else None, pledged,
                     number(item.get("percSharesPledged")),
                     round(pledged / promoter * 100, 3) if promoter and pledged is not None else None,
                     item.get("broadcastDt"), today.isoformat()))
    if len(rows) < 100:
        raise ValueError(f"only {len(rows)} companies mapped to symbols ({unmapped} unmapped)")
    with conn:
        conn.executemany(f"INSERT OR REPLACE INTO shareholding VALUES({','.join('?' * 13)})", rows)
    return f"{len(rows)} companies, {unmapped} names without an NSE symbol"


MACRO_EVENTS_CSV = Path(os.getenv("MACRO_EVENTS_CSV", BASE / "macro_events.csv"))
MACRO_SCHEMA = """
CREATE TABLE IF NOT EXISTS macro_events(
    date_ist TEXT NOT NULL,
    time_ist TEXT NOT NULL,
    event TEXT NOT NULL,
    country TEXT NOT NULL,
    description TEXT,
    scheduled INTEGER NOT NULL,
    source_url TEXT,
    PRIMARY KEY(date_ist, time_ist, event)
) WITHOUT ROWID;
"""


def sync_macro_events(conn) -> str:
    """Copy macro_events.csv (RBI MPC, Union Budget, FOMC, US and India CPI, India GDP; dates and times
    in IST, each with its official source) into the macro_events table. The CSV is kept by hand: add
    the new year's dates when RBI, the Fed, BLS and MoSPI publish them."""
    with open(MACRO_EVENTS_CSV, encoding="utf-8") as handle:
        items = list(csv.DictReader(handle))
    rows = []
    for item in items:
        day, clock = item.get("date_ist", ""), item.get("time_ist", "")
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day) or not re.fullmatch(r"\d{2}:\d{2}", clock) or not item.get("event"):
            raise ValueError(f"macro_events.csv row unreadable: {item}")
        dt.date.fromisoformat(day)
        rows.append((day, clock, item["event"], item.get("country") or "", item.get("description") or None,
                     int(item.get("scheduled") or 1), item.get("source_url") or None))
    with conn:
        conn.execute("DELETE FROM macro_events")
        conn.executemany("INSERT OR REPLACE INTO macro_events VALUES(?,?,?,?,?,?,?)", rows)
    return f"{len(rows)} events, {rows[0][0] if rows else '-'} to {rows[-1][0] if rows else '-'}"


def sync_extras(sessions: int | None = None) -> list[str]:
    """Fill every dataset; return the failures (printed too). Never raises for a dataset's failure."""
    sessions = sessions or int(os.getenv("EOD_EXTRAS_SESSIONS", "5"))
    conn = connect()
    today = dt.datetime.now(IST).date()
    failures = []

    def step(name, fn, *args, **kwargs):
        try:
            result = fn(*args, **kwargs)
            if result is not None:
                print(f"[EOD+] {name}: {result}")
        except Exception as exc:  # noqa: BLE001 - one dataset never stops the others
            failures.append(f"{name}: {type(exc).__name__}: {exc}")
            print(f"[EOD+] {name} FAILED: {type(exc).__name__}: {exc}")

    try:
        step("macro events", sync_macro_events, conn)
        step("F&O ban", sync_ban, conn)
        step("FII/DII", sync_fii_dii, conn)
        step("deals", sync_deals, conn)
        step("index lists", sync_constituents, conn, today)
        step("results calendar", sync_corp_calendar, conn, today)
        step("shareholding/pledge", sync_shareholding, conn, today)
        days = [row[0] for row in conn.execute(
            "SELECT trade_date FROM fo_sessions WHERE complete=1 ORDER BY trade_date DESC LIMIT ?", (sessions,))]
        datasets = [("fo_mwpl", sync_mwpl), ("fo_participant", sync_participant)]
        if OPTIONS != "off":
            datasets.append(("fo_options", sync_options))
        for name, url, parser, table in DAILY_FILES:
            datasets.append((name, functools.partial(sync_daily_file, dataset=name, url=url, parser=parser, table=table)))
        for dataset, fn in datasets:
            done = {row[0] for row in conn.execute("SELECT trade_date FROM extras_sessions WHERE dataset=?", (dataset,))}
            for iso in sorted(set(days) - done):
                step(f"{dataset} {iso}", fn, conn, day=dt.date.fromisoformat(iso))
                time.sleep(1)
    finally:
        conn.close()
    print(f"[EOD+] done, {len(failures)} failure(s)")
    return failures


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sessions", type=int, default=21)
    parser.add_argument("--no-calendar", action="store_true", help="do not refresh the NSE holiday list")
    parser.add_argument("--extras-only", action="store_true", help="only the extras (ban, MWPL, FII/DII ...)")
    parser.add_argument(
        "--extras-sessions", type=int, default=None, help="F&O sessions the extras fill (EOD_EXTRAS_SESSIONS, 5)"
    )
    args = parser.parse_args()
    if args.extras_only:
        return 1 if sync_extras(args.extras_sessions) else 0
    if not args.no_calendar:
        refresh_calendar(args.sessions)
    try:
        sync(args.sessions)
    finally:
        # The extras run even when the sync fails, because the latest-day-only files are gone the next
        # day. Their own failures are printed and never fail this run.
        if os.getenv("EOD_EXTRAS", "1") != "0":
            try:
                sync_extras(args.extras_sessions)
            except Exception as exc:  # noqa: BLE001
                print(f"[EOD+] extras FAILED: {type(exc).__name__}: {exc}")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
