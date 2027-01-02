#!/usr/bin/env python3
"""Upstox market-data recorder (Market Data Feed V3, "full" mode: LTP, volume, OI and five levels).

Key in .env: UPSTOX_ACCESS_TOKEN. The read-only Analytics Token (Upstox Developer Apps, Analytics tab)
lasts a year and needs no daily login; a normal daily access token works too. Records Nifty 200 plus
EXTRA_SYMBOLS cash, one future per symbol, INDEX_FUTURES and the NIFTY 50 index, like the Kotak
recorder. Limits (Upstox V3 docs): 2 connections per user, 2000 instrument keys in full mode.

The feed is Protobuf (MarketDataFeed.proto V3). The few messages needed are decoded here with a
small wire-format reader, so the hash-locked requirements need no protobuf package. Upstox depth has
no order counts; they are stored as 0. Recorder only, with no order code.
"""

from __future__ import annotations

import datetime as dt
import functools
import gzip
import io
import json
import struct
import time
import uuid

import requests

from data_server import make_depth
from recorder_common import (
    BASE,
    IST,
    UA,
    LoginRejected,
    config,
    extra_symbols,
    index_futures,
    instrument_rows,
    load_symbol_maps,
    read_credentials,
    recording_symbols,
    run_recorder,
)
from ws_feed import WebSocketFeed, batches

KEYS = ("UPSTOX_ACCESS_TOKEN",)
AUTHORIZE_URL = "https://api.upstox.com/v3/feed/market-data-feed/authorize"
INSTRUMENTS_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz"
SCRIP_CACHE = BASE / "data" / "upstox_scrip.db"
INDEX_SYMBOL = "NIFTY 50"
INDEX_KEY = "NSE_INDEX|Nifty 50"
SUB_BATCH = 100  # instrument keys per subscribe message


class UpstoxClient:
    def __init__(self, token: str):
        self.token = token

    def authorize(self) -> str:
        """A fresh single-use WebSocket URL; LoginRejected when the token is refused."""
        r = requests.get(
            AUTHORIZE_URL, headers={"Authorization": f"Bearer {self.token}", "Accept": "application/json", **UA}, timeout=20
        )
        if r.status_code in (401, 403):
            raise LoginRejected(f"Upstox token refused (HTTP {r.status_code}); put a new UPSTOX_ACCESS_TOKEN in .env")
        r.raise_for_status()
        url = ((r.json().get("data") or {}).get("authorized_redirect_uri")) or ""
        if not url.startswith("wss://"):
            raise RuntimeError("Upstox authorize answer has no wss:// URL")
        return url


def get_authenticated_client() -> UpstoxClient:
    try:
        env = read_credentials(KEYS)
    except ValueError as exc:
        raise LoginRejected(str(exc)) from exc
    client = UpstoxClient(env["UPSTOX_ACCESS_TOKEN"])
    client.authorize()  # checks the token before the day starts
    return client


# --- Symbols ---


def _instruments() -> list[dict]:
    r = requests.get(INSTRUMENTS_URL, headers=UA, timeout=120)
    r.raise_for_status()
    rows = json.load(gzip.open(io.BytesIO(r.content)))
    if not isinstance(rows, list) or not rows:
        raise RuntimeError("Upstox instrument list is empty")
    return rows


def _fetch_rows(symbols, today: dt.date) -> list[tuple]:
    want, idx_want = set(symbols), set(index_futures())
    rows = _instruments()
    cash = {
        r["trading_symbol"]: r["instrument_key"]
        for r in rows
        if r.get("segment") == "NSE_EQ" and r.get("instrument_type") == "EQ" and r.get("trading_symbol") in want
    }

    def futures():
        by_sym: dict = {}
        for r in rows:
            name = r.get("underlying_symbol") or ""
            if r.get("segment") != "NSE_FO" or r.get("instrument_type") != "FUT" or not (name in want or name in idx_want):
                continue
            try:
                exp = dt.datetime.fromtimestamp(int(r["expiry"]) / 1000, IST).date()
            except (KeyError, TypeError, ValueError, OverflowError, OSError):
                continue
            by_sym.setdefault(name, []).append((exp, r["instrument_key"]))
        return by_sym

    return instrument_rows(symbols, INDEX_KEY, INDEX_SYMBOL, cash, futures, today, "Upstox NSE_EQ")


def symbol_maps(client):
    return load_symbol_maps(SCRIP_CACHE, lambda today: _fetch_rows(recording_symbols(), today), must_have=extra_symbols())


# --- Protobuf wire format (only what MarketDataFeed V3 needs) ---


def _varint(b: bytes, pos: int) -> tuple[int, int]:
    result = shift = 0
    while True:
        if pos >= len(b):
            raise ValueError("truncated varint")
        byte = b[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7
        if shift > 63:
            raise ValueError("varint too long")


def fields(b: bytes):
    """(field number, wire type, value) of one message; value is int, float-bytes or bytes."""
    pos = 0
    while pos < len(b):
        key, pos = _varint(b, pos)
        num, wt = key >> 3, key & 7
        if wt == 0:
            value, pos = _varint(b, pos)
        elif wt == 1:
            value, pos = b[pos : pos + 8], pos + 8
        elif wt == 2:
            length, pos = _varint(b, pos)
            value, pos = b[pos : pos + length], pos + length
        elif wt == 5:
            value, pos = b[pos : pos + 4], pos + 4
        else:
            raise ValueError(f"unsupported wire type {wt}")
        if pos > len(b):
            raise ValueError("truncated field")
        yield num, wt, value


def _f64(v: bytes) -> float:
    return struct.unpack("<d", v)[0]


def _i64(v: int) -> int:
    return v - (1 << 64) if v >= 1 << 63 else v


def _ltpc(b):
    out = {}
    for n, _, v in fields(b):
        if n == 1:
            out["ltp"] = _f64(v)
        elif n == 2:
            out["ltt"] = _i64(v)
        elif n == 3:
            out["ltq"] = _i64(v)
        elif n == 4:
            out["cp"] = _f64(v)
    return out


def _quote(b):
    q = {"bidQ": 0, "bidP": 0.0, "askQ": 0, "askP": 0.0}
    for n, _, v in fields(b):
        if n == 1:
            q["bidQ"] = _i64(v)
        elif n == 2:
            q["bidP"] = _f64(v)
        elif n == 3:
            q["askQ"] = _i64(v)
        elif n == 4:
            q["askP"] = _f64(v)
    return q


def _ohlc_list(b):
    out = []
    for n, _, v in fields(b):
        if n == 1:
            o = {}
            for m, _, w in fields(v):
                if m == 1:
                    o["interval"] = w.decode("utf-8", "replace")
                elif m in (2, 3, 4, 5):
                    o[("open", "high", "low", "close")[m - 2]] = _f64(w)
                elif m == 6:
                    o["vol"] = _i64(w)
            out.append(o)
    return out


def _market_ff(b):
    out = {"quotes": []}
    for n, _, v in fields(b):
        if n == 1:
            out["ltpc"] = _ltpc(v)
        elif n == 2:
            out["quotes"] = [_quote(q) for m, _, q in fields(v) if m == 1]
        elif n == 4:
            out["ohlc"] = _ohlc_list(v)
        elif n == 5:
            out["atp"] = _f64(v)
        elif n == 6:
            out["vtt"] = _i64(v)
        elif n == 7:
            out["oi"] = _f64(v)
        elif n == 9:
            out["tbq"] = _f64(v)
        elif n == 10:
            out["tsq"] = _f64(v)
    return out


def _index_ff(b):
    out = {"index": True}
    for n, _, v in fields(b):
        if n == 1:
            out["ltpc"] = _ltpc(v)
        elif n == 2:
            out["ohlc"] = _ohlc_list(v)
    return out


def _feed(b):
    for n, _, v in fields(b):
        if n == 1:
            return {"ltpc": _ltpc(v)}
        if n == 2:
            for m, _, w in fields(v):
                if m == 1:
                    return _market_ff(w)
                if m == 2:
                    return _index_ff(w)
    return {}


def parse_feed_response(b: bytes) -> dict:
    """FeedResponse -> {"type": int, "feeds": {instrument_key: dict}, "ts": int}."""
    out = {"type": 0, "feeds": {}, "ts": 0}
    for n, _, v in fields(b):
        if n == 1:
            out["type"] = v
        elif n == 2:
            key, feed = "", {}
            for m, _, w in fields(v):
                if m == 1:
                    key = w.decode("utf-8", "replace")
                elif m == 2:
                    feed = _feed(w)
            out["feeds"][key] = feed
        elif n == 3:
            out["ts"] = _i64(v)
    return out


# --- Feed ---


class FullDepthUpstoxFeed(WebSocketFeed):
    BROKER = "Upstox"

    def __init__(self, client, token_to_info, tick_queue):
        super().__init__(client, token_to_info, tick_queue)
        self._by_key = {info["token"]: key for key, info in token_to_info.items()}

    def _login(self):
        return get_authenticated_client()

    def _url(self):
        return self.client.authorize()

    def _subscribe(self, ws):
        keys = [v["token"] for v in self.token_to_info.values()]
        for chunk in batches(keys, SUB_BATCH):
            msg = {"guid": uuid.uuid4().hex[:20], "method": "sub", "data": {"mode": "full", "instrumentKeys": chunk}}
            self.send_binary(ws, json.dumps(msg).encode())  # Upstox wants the request as a binary frame
            time.sleep(config.BATCH_DELAY_SEC)

    def _on_binary(self, data):
        ts = time.time()
        msg = parse_feed_response(data)
        if msg["type"] == 2 or not self.in_market(ts):  # market_info status message
            return
        for ikey, f in msg["feeds"].items():
            self.handle_packet(functools.partial(self._on_feed, ikey, f, ts), detail=f" ({ikey})")

    def _on_feed(self, ikey, f, ts):
        key = self._by_key.get(ikey)
        if key is None or not f:
            return
        info = self.token_to_info[key]
        ltpc = f.get("ltpc") or {}
        day = next((o for o in f.get("ohlc") or [] if o.get("interval") == "1d"), {})
        if info["segment"] == "INDEX" or f.get("index"):
            new = {"ltp": ltpc.get("ltp"), "cum_vol": 0, "atp": 0.0, "best_bid": 0.0, "best_ask": 0.0, "oi": 0,
                   "prev_close": ltpc.get("cp"), "day_high": day.get("high"), "day_low": day.get("low")}
            self.emit_tick(key, info, ts, new)
            return
        quotes = f.get("quotes") or []
        bids = [{"price": q["bidP"], "quantity": q["bidQ"], "orders": 0} for q in quotes[:5]]
        asks = [{"price": q["askP"], "quantity": q["askQ"], "orders": 0} for q in quotes[:5]]
        has_book = bool(quotes)
        new = {
            "ltp": ltpc.get("ltp"),
            "cum_vol": f.get("vtt"),
            "atp": f.get("atp"),
            "best_bid": (bids[0]["price"] or 0.0) if has_book else None,
            "best_ask": (asks[0]["price"] or 0.0) if has_book else None,
            "oi": int(f.get("oi") or 0) if info["segment"] == "FUT" else 0,
            "prev_close": ltpc.get("cp"),
            "day_high": day.get("high"),
            "day_low": day.get("low"),
        }
        extras = {"last_traded_qty": ltpc.get("ltq"), "upper_circuit": None, "lower_circuit": None}
        ltt = ltpc.get("ltt")
        depth = None
        if has_book:
            depth = functools.partial(
                make_depth, receive_ts=ts, exchange_ts=(ltt / 1000.0 if ltt else None), segment=info["segment"],
                symbol=info["symbol"], token=info["token"], sequence_number=None, bids=bids, asks=asks,
                total_buy_qty=f.get("tbq"), total_sell_qty=f.get("tsq"),
            )
        self.emit_tick(key, info, ts, new, extras, depth)


def main():
    run_recorder("Upstox", "UPSTOX", get_authenticated_client, symbol_maps, FullDepthUpstoxFeed)


if __name__ == "__main__":
    main()
