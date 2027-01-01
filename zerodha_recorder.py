#!/usr/bin/env python3
"""Zerodha Kite Connect market-data recorder: ticks with five-level depth (full mode).

Needs the paid Kite Connect plan (the free Personal plan has no market data) and a browser login
every morning, as Kite sessions end overnight:

    venv/bin/python zerodha_recorder.py login                 # prints the Kite login URL
    venv/bin/python zerodha_recorder.py login '<redirect URL or request_token>'

The second call exchanges the request_token (checksum sha256(api_key + request_token + api_secret))
for the day's access token and stores it in data/zerodha_session.json. Keys in .env: ZERODHA_API_KEY,
ZERODHA_API_SECRET. Then `python zerodha_recorder.py` (or the systemd timer) records Nifty 200 plus
EXTRA_SYMBOLS cash, one future per symbol, INDEX_FUTURES and the NIFTY 50 index, like the Kotak
recorder. Without today's session it exits 78 (no automatic restarts) and says how to log in.

Feed: wss://ws.kite.trade, binary big-endian packets, prices in paise (Kite WebSocket docs):
184-byte full packets with depth, 44-byte quote, 32/28-byte index packets. Kite sends OI as an
unsigned 32-bit number, so an OI above 4,294,967,295 (IDEA futures) wraps; it is stored as sent.
Recorder only, with no order code.
"""

from __future__ import annotations

import csv
import datetime as dt
import functools
import hashlib
import io
import json
import struct
import sys
import time
from urllib.parse import parse_qs, urlparse

import requests

import daily_session
from data_server import make_depth
from recorder_common import (
    BASE,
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

KEYS = ("ZERODHA_API_KEY", "ZERODHA_API_SECRET")
API = "https://api.kite.trade"
LOGIN_URL = "https://kite.zerodha.com/connect/login?v=3&api_key={key}"
WS_URL = "wss://ws.kite.trade?api_key={key}&access_token={token}"
SESSION_FILE = BASE / "data" / "zerodha_session.json"
SCRIP_CACHE = BASE / "data" / "zerodha_scrip.db"
LOGIN_HINT = "venv/bin/python zerodha_recorder.py login"
INDEX_SYMBOL = "NIFTY 50"
PRICE_DIV = 100.0
SUB_BATCH = 500  # tokens per subscribe message; the limit is 3000 per connection


class KiteClient:
    """The day's Kite session: API key and access token."""

    def __init__(self, api_key: str, access_token: str):
        self.api_key = api_key
        self.access_token = access_token

    def headers(self) -> dict:
        return {"X-Kite-Version": "3", "Authorization": f"token {self.api_key}:{self.access_token}", **UA}

    def get(self, path: str, timeout: float = 60) -> requests.Response:
        return requests.get(API + path, headers=self.headers(), timeout=timeout)


# --- Login ---


def request_token_from(text: str) -> str:
    """The request_token from a Kite redirect URL, or `text` itself when it is the bare token."""
    text = text.strip()
    if "://" in text or "request_token=" in text:
        token = parse_qs(urlparse(text).query).get("request_token", [""])[0]
        if not token:
            raise ValueError("the URL has no request_token")
        return token
    return text


def exchange_request_token(api_key: str, api_secret: str, request_token: str) -> str:
    """POST /session/token; returns the access token, LoginRejected when Kite refuses."""
    checksum = hashlib.sha256((api_key + request_token + api_secret).encode()).hexdigest()
    r = requests.post(
        API + "/session/token",
        data={"api_key": api_key, "request_token": request_token, "checksum": checksum},
        headers={"X-Kite-Version": "3", **UA},
        timeout=30,
    )
    body = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
    token = (body.get("data") or {}).get("access_token")
    if r.status_code != 200 or not token:
        raise LoginRejected(f"Kite refused the request_token: HTTP {r.status_code} {body.get('message', '')}".strip())
    return token


def cmd_login(argv) -> int:
    env = read_credentials(KEYS)
    if not argv:
        print(LOGIN_URL.format(key=env["ZERODHA_API_KEY"]))
        print("Open it, log in, then run: zerodha_recorder.py login '<the redirect URL>'")
        return 0
    token = exchange_request_token(env["ZERODHA_API_KEY"], env["ZERODHA_API_SECRET"], request_token_from(argv[0]))
    daily_session.save(SESSION_FILE, {"access_token": token})
    print(f"Zerodha session saved for {dt.date.today()} in {SESSION_FILE}")
    return 0


def get_authenticated_client() -> KiteClient:
    """Today's stored session, checked with /user/profile; LoginRejected when missing or refused."""
    env = read_credentials(KEYS)
    session = daily_session.load(SESSION_FILE, "Zerodha", LOGIN_HINT)
    client = KiteClient(env["ZERODHA_API_KEY"], session["access_token"])
    r = client.get("/user/profile", timeout=20)
    if r.status_code in (401, 403):
        raise LoginRejected(f"Zerodha session refused (HTTP {r.status_code}). Log in again: {LOGIN_HINT}")
    r.raise_for_status()
    return client


# --- Symbols ---


def _instruments(client: KiteClient, exchange: str) -> list[dict]:
    r = client.get(f"/instruments/{exchange}")
    r.raise_for_status()
    rows = list(csv.DictReader(io.StringIO(r.content.decode("utf-8-sig", "replace"))))
    if not rows:
        raise RuntimeError(f"Kite instrument list {exchange} is empty")
    return rows


def _fetch_rows(client: KiteClient, symbols, today: dt.date) -> list[tuple]:
    """(token, segment, symbol, expiry) rows from the Kite instrument lists (NSE and NFO)."""
    want, idx_want = set(symbols), set(index_futures())
    nse = _instruments(client, "NSE")
    cash = {r["tradingsymbol"]: r["instrument_token"] for r in nse if r.get("segment") == "NSE" and r.get("instrument_type") == "EQ"}
    index = next((r["instrument_token"] for r in nse if r.get("segment") == "INDICES" and r.get("tradingsymbol") == INDEX_SYMBOL), None)
    if index is None:
        raise RuntimeError("NIFTY 50 not in the Kite NSE instrument list")

    def futures():
        by_sym: dict = {}
        for r in _instruments(client, "NFO"):
            name = r.get("name", "")
            if r.get("segment") != "NFO-FUT" or not (name in want or name in idx_want):
                continue
            try:
                exp = dt.date.fromisoformat(r.get("expiry", ""))
            except ValueError:
                continue
            by_sym.setdefault(name, []).append((exp, r["instrument_token"]))
        return by_sym

    return instrument_rows(symbols, index, INDEX_SYMBOL, {s: t for s, t in cash.items() if s in want}, futures, today, "Kite NSE EQ")


def symbol_maps(client):
    return load_symbol_maps(SCRIP_CACHE, lambda today: _fetch_rows(client, recording_symbols(), today), must_have=extra_symbols())


# --- Packets ---


def split_packets(data: bytes) -> list[bytes]:
    """Packets of one binary frame: int16 count, then per packet int16 length and the bytes."""
    if len(data) < 2:
        return []  # 1-byte heartbeat
    (count,) = struct.unpack_from(">H", data, 0)
    out, pos = [], 2
    for _ in range(count):
        if pos + 2 > len(data):
            raise ValueError("truncated Kite frame")
        (length,) = struct.unpack_from(">H", data, pos)
        packet = data[pos + 2 : pos + 2 + length]
        if len(packet) != length:
            raise ValueError("truncated Kite packet")
        out.append(packet)
        pos += 2 + length
    return out


def parse_packet(p: bytes) -> dict:
    """One Kite packet as a dict; prices stay in paise."""
    n = len(p)
    u = lambda a: struct.unpack_from(">I", p, a)[0]  # noqa: E731
    out = {"token": u(0), "ltp": u(4)}
    if n in (28, 32):  # index
        out.update(high=u(8), low=u(12), open=u(16), close=u(20), index=True)
        if n == 32:
            out["exchange_ts"] = u(28)
        return out
    if n in (44, 184):
        out.update(ltq=u(8), atp=u(12), volume=u(16), tbq=u(20), tsq=u(24), open=u(28), high=u(32), low=u(36), close=u(40))
        if n == 184:
            out.update(ltt=u(44), oi=u(48), exchange_ts=u(60))
            levels = []
            for pos in range(64, 184, 12):
                qty, price, orders = struct.unpack_from(">IIH", p, pos)
                levels.append({"price": price, "quantity": qty, "orders": orders})
            out["bids"], out["asks"] = levels[:5], levels[5:]
        return out
    if n == 8:
        return out
    raise ValueError(f"unknown Kite packet length {n}")


# --- Feed ---


class FullDepthZerodhaFeed(WebSocketFeed):
    BROKER = "Zerodha"

    def __init__(self, client, token_to_info, tick_queue):
        super().__init__(client, token_to_info, tick_queue)
        self._by_token = {info["token"]: key for key, info in token_to_info.items()}

    def _login(self):
        return get_authenticated_client()

    def _url(self):
        return WS_URL.format(key=self.client.api_key, token=self.client.access_token)

    def _subscribe(self, ws):
        tokens = [int(v["token"]) for v in self.token_to_info.values()]
        for chunk in batches(tokens, SUB_BATCH):
            ws.send(json.dumps({"a": "subscribe", "v": chunk}))
            ws.send(json.dumps({"a": "mode", "v": ["full", chunk]}))
            time.sleep(config.BATCH_DELAY_SEC)

    def _on_text(self, text):
        msg = json.loads(text)
        if msg.get("type") == "error":
            print(f"[FEED] Kite error message: {msg.get('data')}")

    def _on_binary(self, data):
        ts = time.time()
        if not self.in_market(ts):
            return
        for packet in split_packets(data):
            self.handle_packet(functools.partial(self._on_packet, packet, ts), detail=f" ({len(packet)}-byte packet)")

    def _on_packet(self, packet, ts):
        p = parse_packet(packet)
        key = self._by_token.get(str(p["token"]))
        if key is None:
            return
        info = self.token_to_info[key]
        if info["segment"] == "INDEX" or p.get("index"):
            new = {"ltp": p["ltp"] / PRICE_DIV, "cum_vol": 0, "atp": 0.0, "best_bid": 0.0, "best_ask": 0.0, "oi": 0,
                   "prev_close": p.get("close", 0) / PRICE_DIV, "day_high": p.get("high", 0) / PRICE_DIV,
                   "day_low": p.get("low", 0) / PRICE_DIV}
            self.emit_tick(key, info, ts, new)
            return
        bids, asks = p.get("bids"), p.get("asks")
        best = lambda side, other: (side[0]["price"] / PRICE_DIV if side[0]["price"] else 0.0) if side is not None else None  # noqa: E731
        new = {
            "ltp": p["ltp"] / PRICE_DIV,
            "cum_vol": p.get("volume"),
            "atp": p.get("atp", 0) / PRICE_DIV,
            "best_bid": best(bids, asks),
            "best_ask": best(asks, bids),
            "oi": p.get("oi", 0) if info["segment"] == "FUT" else 0,
            "prev_close": p.get("close", 0) / PRICE_DIV,
            "day_high": p.get("high", 0) / PRICE_DIV,
            "day_low": p.get("low", 0) / PRICE_DIV,
        }
        extras = {"last_traded_qty": p.get("ltq"), "upper_circuit": None, "lower_circuit": None}
        depth = None
        if bids is not None:
            depth = functools.partial(
                make_depth, receive_ts=ts, exchange_ts=p.get("exchange_ts") or None, segment=info["segment"],
                symbol=info["symbol"], token=info["token"], sequence_number=None, bids=bids, asks=asks,
                total_buy_qty=p.get("tbq"), total_sell_qty=p.get("tsq"), price_divisor=PRICE_DIV,
            )
        self.emit_tick(key, info, ts, new, extras, depth)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "login":
        raise SystemExit(cmd_login(sys.argv[2:]))
    run_recorder("Zerodha", "ZERODHA", get_authenticated_client, symbol_maps, FullDepthZerodhaFeed)


if __name__ == "__main__":
    main()
