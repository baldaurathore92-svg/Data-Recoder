#!/usr/bin/env python3
"""Kotak Neo historical candles, downloaded through history_common.

Only the Kotak-specific parts live here: login, the instrument master, one historical-data request and
how its answers map onto the common errors. The login is the recorder's (kotak_recorder: TOTP, then
MPIN, at most two attempts, so a wrong MPIN cannot lock the account) with the KOTAK_* keys in .env.

The Neo endpoint (GET <baseUrl>/market-data/1.0/historical/details, SDK NeoAPI.historical_data):
  - intervals 1, 3, 5, 10, 15, 30, 60 minutes and daily; one request covers at most 30 days of 1-5 minute
    candles, 60 days of 10-15 minute, 90 days of 30-60 minute and 180 days of daily candles;
  - nothing older than five years ("fromDate cannot be older than 5 years"), so the oldest day moves
    forward one day every day;
  - only live instruments: expired contracts and delisted stocks return nothing;
  - the open-interest column is not filled yet (Phase 1 of the API), so OI is stored as 0;
  - candles start at 09:08 on some days (pre-open), as Kotak sends them.
Measured on 2026-12-31: a 30-day 1-minute request takes about 1.5 s; back-to-back requests 0.3 s apart
get HTTP 429, one every 0.5 s does not. The defaults below stay under that.

Groups (--groups): equity = Nifty 200, index = the indices below, futures = live NSE futures. Options
are not offered: their history is a few weeks long and the strike format is not verified.

Data: history/kotak/kotak_history.db (and history/kotak/parquet after `export`).

Examples:
  python3 kotak_history.py run --groups equity index                    # Nifty 200 + indices, 1-minute
  python3 kotak_history.py run --symbols FORCEMOT WELCORP --timeframe 1d
  python3 kotak_history.py search "nifty"
  python3 kotak_history.py stats
Stopping (Ctrl+C, SIGTERM, a crash) is safe: the same command resumes where it stopped.

Do not run it while the Kotak recorder is recording: a second login of the same account during market
hours is not tested and could end the recorder's session.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
import sys

os.environ.setdefault("NEO_LOG_FILE_ENABLED", "false")  # as in kotak_recorder: no SDK log files

import history_common as hc  # noqa: E402
from kotak_recorder import _expiry, _fetch_segment, get_authenticated_client  # noqa: E402
from recorder_common import LoginRejected  # noqa: E402

# --- API Settings ---

# Canonical timeframe -> Neo interval name.
INTERVALS = {
    "1m": "1min",
    "3m": "3min",
    "5m": "5min",
    "10m": "10min",
    "15m": "15min",
    "30m": "30min",
    "1h": "60min",
    "1d": "D",
}
# Days one request may cover, per interval (Neo limits). Daily stays one day under 180.
CHUNKS = {
    "1m": ("days", 30),
    "3m": ("days", 30),
    "5m": ("days", 30),
    "10m": ("days", 60),
    "15m": ("days", 60),
    "30m": ("days", 90),
    "1h": ("days", 90),
    "1d": ("days", 179),
}
# Kotak publishes no limit; 0.3 s apart was refused, 0.5 s apart was not (2026-12-31). Change it in .env:
# KOTAK_HISTORY_RATE_LIMIT=1:1,60:40,3600:2400 (and KOTAK_HISTORY_MIN_GAP_SEC).
RATE_LIMIT = hc.RateLimit(windows=((1.0, 1), (60.0, 40), (3600.0, 2400)))
HISTORY_YEARS = 5
# The `index` group: Neo asks for an index by its name (nse_cm|Nifty 50), not by a number.
DEFAULT_INDICES = (
    "Nifty 50",
    "Nifty Bank",
    "Nifty Fin Service",
    "Nifty Next 50",
    "Nifty 100",
    "Nifty 200",
    "Nifty 500",
    "Nifty Midcap 50",
)  # India VIX is refused ("Invalid neosymbol") under every spelling tried
SEGMENTS = {"NSE": "nse_cm", "NFO": "nse_fo", "BSE": "bse_cm"}
SESSION_WORDS = ("session", "unauthor", "invalid token", "token expired", "not logged in", "login again", "jwt")


def oldest_day(today: dt.date | None = None) -> dt.date:
    """The oldest day Neo serves: five years back, plus two days of margin (the exact day is refused)."""
    today = today or hc.now_ist().date()
    try:
        back = today.replace(year=today.year - HISTORY_YEARS)
    except ValueError:  # 29 February
        back = today.replace(year=today.year - HISTORY_YEARS, day=28)
    return back + dt.timedelta(days=2)


def candle_seconds(text) -> int | None:
    """Unix seconds of a Neo candle time such as 2026-12-01T09:15:00+0530; None if unreadable."""
    try:
        moment = dt.datetime.fromisoformat(str(text))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=hc.IST)
    return int(moment.timestamp())


def _code(answer: dict):
    fault = answer.get("fault") if isinstance(answer.get("fault"), dict) else {}
    code = fault.get("code") or answer.get("code") or answer.get("StatusCode")
    try:
        return int(code)
    except (TypeError, ValueError):
        return None


def _message(answer: dict) -> str:
    fault = answer.get("fault") if isinstance(answer.get("fault"), dict) else {}
    parts = (fault.get("message"), answer.get("message"), answer.get("error"), answer.get("Error"))
    return " ".join(str(p) for p in parts if p) or str(answer)[:300]


def classify(code: int | None, message: str) -> Exception | None:
    """The common error for a Neo answer that holds no candles; None when it means "no candles"."""
    low = message.lower()
    if "no data" in low or "older than" in low:
        return None  # no candles in this window; the walk stops after a year of empty windows
    if code == 429 or "too many request" in low or "rate limit" in low:
        return hc.RateLimited(f"{code} {message}")
    if code in (401, 403) or any(words in low for words in SESSION_WORDS):
        return hc.SessionExpired(f"{code} {message}")
    if code is None or code >= 500 or "unexpected response" in low or "try again" in low:
        return hc.TemporaryError(f"{code} {message}")
    return hc.PermanentError(f"{code} {message}")  # 400/422: bad symbol or interval; asked again next run


# --- Broker ---


class KotakHistory(hc.HistoryBroker):
    name = "kotak"
    label = "Kotak Neo"
    rate_limit = RATE_LIMIT
    chunks = CHUNKS
    earliest = {"*": oldest_day()}
    default_indices = DEFAULT_INDICES
    derivative_exchanges = ("NFO",)

    def __init__(self, options=None) -> None:
        super().__init__(options)
        self.client = None
        self._fresh = False  # logged in by instrument_master and not yet used by the downloader

    def earliest_for(self, instrument, timeframe):
        return max(oldest_day(), super().earliest_for(instrument, timeframe))

    def login(self) -> None:
        if self._fresh and self.client is not None:
            self._fresh = False  # the master download just logged in; one login per run is enough
            return
        try:
            self.client = get_authenticated_client()
        except ValueError as exc:  # missing or malformed keys in .env
            raise hc.LoginRefused(str(exc)) from exc
        except LoginRejected as exc:
            raise hc.LoginRefused(str(exc)) from exc
        logging.getLogger("neo_api_client").setLevel(logging.CRITICAL)  # error lines repeat every answer
        hc.log("[login] Kotak Neo logged in (KOTAK_* credentials)")

    def instrument_master(self) -> list[hc.Instrument]:
        """NSE EQ-series stocks and live NSE stock and index futures from the Neo scrip masters, plus the indices."""
        if self.client is None:
            self.login()
            self._fresh = True
        items = [hc.Instrument("NSE", name.upper(), "INDEX", name, name) for name in DEFAULT_INDICES]
        for r in _fetch_segment(self.client, "nse_cm"):
            name, token = (r.get("pSymbolName") or "").strip(), str(r.get("pSymbol") or "").strip()
            if r.get("pGroup") == "EQ" and name and token:
                items.append(hc.Instrument("NSE", name.upper(), "EQ", token, r.get("pTrdSymbol") or name))
        for r in _fetch_segment(self.client, "nse_fo"):
            kind, name = r.get("pInstType"), (r.get("pSymbolName") or "").strip()
            token = str(r.get("pSymbol") or "").strip()
            if kind not in ("FUTSTK", "FUTIDX") or not name or not token:
                continue
            expiry = _expiry(r)
            if expiry is None:
                continue
            try:
                lot = int(float(r.get("lLotSize") or 0)) or None
            except (TypeError, ValueError, OverflowError):
                lot = None
            items.append(
                hc.Instrument(
                    "NFO",
                    (r.get("pTrdSymbol") or f"{name} FUT {expiry}").upper(),
                    "FUT",
                    token,
                    name,
                    expiry=expiry.isoformat(),
                    underlying=name.upper(),
                    lot_size=lot,
                )
            )
        return items

    def fetch(self, instrument, timeframe, start, end):
        segment = SEGMENTS.get(instrument.exchange)
        if segment is None:
            raise hc.PermanentError(f"exchange {instrument.exchange} is not served")
        try:
            answer = self.client.historical_data(
                neosymbol=f"{segment}|{instrument.token}",
                interval=INTERVALS[timeframe],
                from_date=f"{start:%Y-%m-%d}",
                to_date=f"{end:%Y-%m-%d}",
            )
        except Exception as exc:  # transport failure inside the SDK: never a rejection for good
            raise hc.TemporaryError(f"{type(exc).__name__}: {exc}") from exc
        if not isinstance(answer, dict):
            raise hc.TemporaryError(f"unexpected answer type {type(answer).__name__}")
        data = answer.get("data")
        if str(answer.get("status") or "").lower() == "success" and isinstance(data, dict):
            rows = data.get("candles") or []
            if not isinstance(rows, list):
                raise hc.TemporaryError("candles is not a list")
            candles = []
            for row in rows:
                if isinstance(row, (list, tuple)) and len(row) >= 6:
                    ts = candle_seconds(row[0])
                    if ts is not None and timeframe == "1d":
                        # Older daily candles are stamped 00:00, the current session's 09:15; one stamp
                        # per day keeps a later download from storing the same day twice.
                        ts = hc.ist_seconds(hc.ist_date(ts))
                    candles.append((ts, *row[1:6], 0))  # OI not filled yet
                else:
                    candles.append((None,) * 7)  # counted as rejected by the store
            return candles
        error = classify(_code(answer), _message(answer))
        if error is None:
            return []
        raise error


BROKER = KotakHistory


def main(argv: list[str] | None = None) -> int:
    return hc.main(BROKER, argv)


if __name__ == "__main__":
    sys.exit(main())
