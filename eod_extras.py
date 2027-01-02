#!/usr/bin/env python3
"""NSE's free end-of-day extras, stored in data/eod.db next to the bhavcopy (eod_loader.py).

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
F&O sessions (default 5). Each dataset is independent: a failure is printed and the others still run,
and a malformed file is skipped whole. eod_loader.py runs this after its own sync; by hand:
`python3 eod_extras.py [--sessions N]`.
"""

from __future__ import annotations

import argparse
import datetime as dt
import io
import math
import os
import re
import time
import zipfile

import requests

import eod_loader
from eod_loader import IST, UA, number, parse_trade_date, read_csv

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
SCHEMA = """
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


def get(url: str) -> requests.Response:
    return eod_loader.get(url)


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
    response = get(eod_loader.FO_UDIFF.format(day))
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


def run(sessions: int | None = None) -> list[str]:
    """Fill every dataset; return the failures (printed too). Never raises for a dataset's failure."""
    sessions = sessions or int(os.getenv("EOD_EXTRAS_SESSIONS", "5"))
    conn = eod_loader.connect()
    conn.executescript(SCHEMA)
    today = dt.datetime.now(IST).date()
    failures = []

    def step(name, fn, *args):
        try:
            result = fn(*args)
            if result is not None:
                print(f"[EOD+] {name}: {result}")
        except Exception as exc:  # noqa: BLE001 - one dataset never stops the others
            failures.append(f"{name}: {type(exc).__name__}: {exc}")
            print(f"[EOD+] {name} FAILED: {type(exc).__name__}: {exc}")

    try:
        step("F&O ban", sync_ban, conn)
        step("FII/DII", sync_fii_dii, conn)
        step("deals", sync_deals, conn)
        step("index lists", sync_constituents, conn, today)
        days = [row[0] for row in conn.execute(
            "SELECT trade_date FROM fo_sessions WHERE complete=1 ORDER BY trade_date DESC LIMIT ?", (sessions,))]
        datasets = [("fo_mwpl", sync_mwpl), ("fo_participant", sync_participant)]
        if OPTIONS != "off":
            datasets.append(("fo_options", sync_options))
        for dataset, fn in datasets:
            done = {row[0] for row in conn.execute("SELECT trade_date FROM extras_sessions WHERE dataset=?", (dataset,))}
            for iso in sorted(set(days) - done):
                step(f"{dataset} {iso}", fn, conn, dt.date.fromisoformat(iso))
                time.sleep(1)
    finally:
        conn.close()
    print(f"[EOD+] done, {len(failures)} failure(s)")
    return failures


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sessions", type=int, default=None, help="F&O sessions to fill (EOD_EXTRAS_SESSIONS, 5)")
    args = parser.parse_args()
    return 1 if run(args.sessions) else 0


if __name__ == "__main__":
    raise SystemExit(main())
