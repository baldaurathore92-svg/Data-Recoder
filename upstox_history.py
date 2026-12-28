#!/usr/bin/env python3
"""Upstox public historical candles (daily and intraday), downloaded through history_common.

No login and no extra package: the Upstox V3 candle API is public. Only the Upstox-specific parts live
here: the instrument list, the candle and intraday requests, the holiday list, how HTTP errors map onto
the common ones, and the Upstox rules for derivatives (daily candles from 2022, refreshed on the expiry
evening only for futures and index options, whose nightly volume fits the rate limit).

Groups (--groups): equity = Nifty 200, index = 10 major indices, futures, idxopt and stkopt = every live
NSE future, index option and stock option. Daily candles reach back to about 2000 for stocks and 1990
for indices; intraday candles start in January 2022.

Data: history/upstox/upstox_history.db.

Examples:
  python3 upstox_history.py run --groups equity index futures
  python3 upstox_history.py run --symbols RELIANCE --timeframe 1d
  sudo python3 upstox_history.py install --user datarecorder --groups equity index futures --start
  python3 upstox_history.py stats
"""

from __future__ import annotations

import datetime as dt
import gzip
import io
import json
import sys
import urllib.error
import urllib.parse

import history_common as hc

# --- API Settings ---

API = "https://api.upstox.com/v3/historical-candle"
INTRADAY_API = "https://api.upstox.com/v3/historical-candle/intraday"
INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz"
HOLIDAYS_URL = "https://api.upstox.com/v2/market/holidays"
MINUTE_START = dt.date(2022, 1, 1)  # first month with intraday data; its first session is 2022-01-03
DAILY_START = dt.date(1990, 1, 1)  # earliest daily request; index history begins in 1990
# Canonical timeframe -> (V3 unit, interval).
UNITS = {
    "1m": ("minutes", 1),
    "3m": ("minutes", 3),
    "5m": ("minutes", 5),
    "10m": ("minutes", 10),
    "15m": ("minutes", 15),
    "30m": ("minutes", 30),
    "1h": ("hours", 1),
    "1d": ("days", 1),
}
# What one request may cover: one month for 1-15 minutes, a quarter for 30 minutes and hours, a decade
# for days.
CHUNKS = {
    "1m": ("months", 1),
    "3m": ("months", 1),
    "5m": ("months", 1),
    "10m": ("months", 1),
    "15m": ("months", 1),
    "30m": ("months", 3),
    "1h": ("months", 3),
    "1d": ("months", 120),
}
# Upstox caps are 50/s, 500/min and 2000 per 30 min. At 60/min a 30-minute window holds 1800 requests,
# under the 2000 cap that would bind first, so a run never hits a long forced pause.
RATE_LIMIT = hc.RateLimit(windows=((1.0, 3), (60.0, 60), (1800.0, 1850)))
INDEX_KEYS = (
    "NSE_INDEX|Nifty 50",
    "NSE_INDEX|Nifty Bank",
    "NSE_INDEX|Nifty Fin Service",
    "NSE_INDEX|NIFTY MID SELECT",
    "NSE_INDEX|Nifty Next 50",
    "NSE_INDEX|Nifty 100",
    "NSE_INDEX|Nifty 200",
    "NSE_INDEX|Nifty 500",
    "NSE_INDEX|India VIX",
    "BSE_INDEX|SENSEX",
)
EXCHANGES = {"NSE_EQ": "NSE", "NSE_INDEX": "NSE", "BSE_INDEX": "BSE", "NSE_FO": "NFO"}  # segment -> exchange


def epoch(text) -> int | None:
    """Unix seconds of an Upstox candle timestamp (ISO text with its +05:30 offset); None if unreadable."""
    try:
        moment = dt.datetime.fromisoformat(str(text))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=hc.IST)
    return int(moment.timestamp())


def expiry_date(value) -> str:
    """Expiry as an ISO date in IST; the instrument list stores it as epoch milliseconds."""
    try:
        return dt.datetime.fromtimestamp(value / 1000, hc.IST).date().isoformat() if value else ""
    except (TypeError, ValueError, OverflowError, OSError):
        return ""


INT32_WRAP = 2**32
HIGH_OI = 1_000_000_000  # from here on a derivative's daily OI is refreshed nightly (see refresh_daily)


def unwrap_int32(value):
    """Upstox's volume or OI after a 32-bit overflow: a count above 2,147,483,647 arrives negative.

    Vodafone Idea (IDEA) trades more shares than that on busy days (daily volume -81 million, futures
    OI -2.14 billion). A value from -2**31 to -1 is such a wrap and gets 2**32 back; anything else is
    returned as sent, so a real broken value is still refused by the candle check.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, int) and -(2**31) <= value < 0:
        return value + INT32_WRAP
    return value


def get_candles(url: str) -> list[hc.Candle]:
    """One candle request, with HTTP and payload errors turned into the common error classes."""
    try:
        body = json.loads(hc.http_get(url))
        rows = body["data"]["candles"]
        if not isinstance(rows, list):
            raise ValueError("candles is not a list")
    except urllib.error.HTTPError as exc:
        try:
            text = exc.read()[:300].decode(errors="replace")
        except Exception:
            text = ""
        message = f"HTTP {exc.code} {text[:160]}"
        retry_after = str((exc.headers or {}).get("Retry-After") or "").strip()
        wait = float(retry_after) if retry_after.isascii() and retry_after.isdigit() else None
        if exc.code == 429:
            raise hc.RateLimited(message, wait) from exc
        if exc.code >= 500:
            raise (hc.RateLimited(message, wait) if wait else hc.TemporaryError(message)) from exc
        if exc.code == 403:  # the CDN edge can block a client for a short while
            raise hc.RateLimited(message, 30.0) from exc
        raise hc.PermanentError(message) from exc
    except hc.TRANSIENT as exc:
        raise hc.TemporaryError(f"{type(exc).__name__}: {exc}") from exc
    candles = []
    for c in rows:
        if isinstance(c, (list, tuple)) and len(c) >= 6:
            oi = c[6] if len(c) > 6 else 0
            candles.append((epoch(c[0]), c[1], c[2], c[3], c[4], unwrap_int32(c[5]), unwrap_int32(oi)))
        else:
            candles.append((None,) * 7)  # counted as rejected by the store
    return candles


# --- Broker ---


class UpstoxHistory(hc.HistoryBroker):
    name = "upstox"
    label = "Upstox"
    rate_limit = RATE_LIMIT
    chunks = CHUNKS
    earliest = {"1d": DAILY_START, "*": MINUTE_START}
    default_indices = INDEX_KEYS
    derivative_exchanges = ("NFO",)

    def login(self) -> None:
        """The historical API is public: nothing to log in to."""

    def holidays(self) -> set[dt.date]:
        body = json.loads(hc.http_get(HOLIDAYS_URL))
        return {
            dt.date.fromisoformat(d["date"])
            for d in body.get("data", [])
            if d.get("holiday_type") == "TRADING_HOLIDAY" and "NSE" in (d.get("closed_exchanges") or [])
        }

    def instrument_master(self) -> list[hc.Instrument]:
        """NSE equities, NSE and BSE indices, and NSE futures and options from the public instrument list."""
        rows = json.load(gzip.open(io.BytesIO(hc.download(INSTRUMENTS_URL))))
        items = []
        for r in rows:
            segment, key = r.get("segment"), r.get("instrument_key")
            exchange = EXCHANGES.get(segment)
            if not exchange or not key:
                continue
            symbol = str(r.get("trading_symbol") or "").upper()
            name = str(r.get("name") or "")
            kind = r.get("instrument_type")
            if segment == "NSE_EQ":
                if kind == "EQ":
                    items.append(hc.Instrument(exchange, symbol, "EQ", key, name))
            elif segment in ("NSE_INDEX", "BSE_INDEX"):
                items.append(hc.Instrument(exchange, symbol, "INDEX", key, name))
            elif kind in hc.DERIVATIVE_KINDS:
                items.append(
                    hc.Instrument(
                        exchange,
                        symbol,
                        kind,
                        key,
                        name,
                        expiry=expiry_date(r.get("expiry")),
                        underlying=str(r.get("underlying_symbol") or "").upper(),
                        strike=r.get("strike_price") if kind != "FUT" else None,
                        lot_size=r.get("lot_size"),
                    )
                )
        return items

    def earliest_for(self, instrument, timeframe):
        # A derivative listed in 2022 or later: its daily candles start there too.
        return MINUTE_START if instrument.derivative else super().earliest_for(instrument, timeframe)

    def refresh_daily(self, instrument, has_daily, expiry_evening, latest_oi=0):
        # adjust_intraday needs each day's daily OI once a contract's OI nears the 32-bit range, so such
        # a contract (IDEA futures: a few, not thousands) gets its daily candles every night. The OI of
        # its newest minute is already unwrapped once, so it shows the climb well before 2**32.
        if instrument.derivative and latest_oi >= HIGH_OI:
            return True
        # Stock options skip the expiry-evening refresh: about 37k requests in one night would exceed
        # the rate limit. Their full data is in the intraday table.
        if instrument.group == "stkopt":
            return not has_daily
        return super().refresh_daily(instrument, has_daily, expiry_evening, latest_oi)

    def adjust_intraday(self, instrument, timeframe, candles, daily):
        """Fix intraday OI that wrapped more than once, using the same day's daily OI.

        Upstox's daily OI is exact, its intraday OI is a 32-bit number: above 4,294,967,296 it wraps
        again (IDEA FUT 29 DEC 26 reached 6.45 billion), which unwrap_int32 alone cannot see. Intraday OI
        stays within far less than 2**31 of the day's closing OI, so the right value is the raw one plus
        the whole number of 2**32 steps that brings it closest to the daily OI.
        """
        fixed = []
        for c in candles:
            try:
                oi, day_oi = c[6], daily.get(hc.ist_date(int(c[0])), (None, None))[1]
            except (TypeError, ValueError, IndexError, OverflowError, OSError):
                fixed.append(c)
                continue
            if isinstance(oi, int) and not isinstance(oi, bool) and isinstance(day_oi, int):
                # Half rounds up: a difference of exactly 2**31 is one wrap (Python's round() would
                # round 0.5 to even and leave it unfixed).
                wraps = (day_oi - oi + INT32_WRAP // 2) // INT32_WRAP
                if wraps >= 1:
                    c = (*c[:6], oi + wraps * INT32_WRAP, *c[7:])
            fixed.append(c)
        return fixed

    def fetch(self, instrument, timeframe, start, end):
        unit, n = UNITS[timeframe]
        key = urllib.parse.quote(instrument.token, safe="")
        # The V3 path puts the end date before the start date: .../to_date/from_date.
        return get_candles(f"{API}/{key}/{unit}/{n}/{end.isoformat()}/{start.isoformat()}")

    def fetch_today(self, instrument, timeframe):
        """Today's candles; this endpoint is authoritative for the current session."""
        unit, n = UNITS[timeframe]
        if unit == "days":
            return None
        return get_candles(f"{INTRADAY_API}/{urllib.parse.quote(instrument.token, safe='')}/{unit}/{n}")


BROKER = UpstoxHistory


def main(argv: list[str] | None = None) -> int:
    return hc.main(BROKER, argv)


if __name__ == "__main__":
    sys.exit(main())
