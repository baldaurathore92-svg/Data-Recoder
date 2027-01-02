#!/usr/bin/env python3
"""Kotak Neo pre-open recorder: the 09:00-09:15 packets that kotak_recorder.py drops, in their own file.

NSE's pre-open: orders are entered 09:00-09:08, matched at the equilibrium price about 09:08, and
09:08-09:15 is the buffer before the normal open. kotak_recorder.py keeps only 09:15 onwards, because
pre-open packets carry the previous day's cumulative volume. This script runs beside it with its own
login (Neo keeps both sessions; two sessions were checked side by side on 2027-01-02) and never
touches the recorder's files or cache.

Output: full_depth_data/kotak/preopen/kotak_preopen_YYYY-MM-DD.db (PREOPEN_DIR)
- packets: a changed packet of an instrument, at most one per PREOPEN_MIN_GAP_SEC (1 s); the raw SDK
  message is kept (zlib JSON), because what Neo sends in pre-open is what this test finds out.
- snapshots: the last packet of every instrument at 09:08:00 (end of order entry, "order_entry") and
  at the end ("end"): ltp (the equilibrium price during pre-open), total buy and sell quantity, book.
- events: connect, disconnect and reconnect.

Window: PREOPEN_START (08:59) to PREOPEN_END (09:15). Run: `python3 kotak_preopen.py`; the
kotak-preopen timer starts it Mon-Fri at 08:55 IST. Instruments: the recorder's list (Nifty 200,
EXTRA_SYMBOLS, futures, EXTRA_INDICES; no options).
"""

from __future__ import annotations

import json
import os
import queue
import signal
import sqlite3
import threading
import time
import zlib
from pathlib import Path

import kotak_recorder
from recorder_common import BASE, build_maps, is_trading_day, now, recording_symbols, today_ts
from recorder_common import config

START = os.getenv("PREOPEN_START", "08:59")
ORDER_ENTRY_END = os.getenv("PREOPEN_ORDER_ENTRY_END", "09:08")
END = os.getenv("PREOPEN_END", "09:15")
MIN_GAP_SEC = float(os.getenv("PREOPEN_MIN_GAP_SEC", "1"))
MAX_ROWS = int(os.getenv("PREOPEN_MAX_ROWS", "400000"))  # about 150 MB; past it only snapshots are kept
OUT_DIR = Path(os.getenv("PREOPEN_DIR", BASE / "full_depth_data" / "kotak" / "preopen"))

SCHEMA = """
CREATE TABLE IF NOT EXISTS packets(
    ts REAL NOT NULL,
    exchange_ts INTEGER,
    segment TEXT NOT NULL,
    symbol TEXT NOT NULL,
    token TEXT NOT NULL,
    ltp REAL,
    cum_vol INTEGER,
    total_buy_qty INTEGER,
    total_sell_qty INTEGER,
    best_bid REAL,
    best_ask REAL,
    book TEXT,
    raw BLOB
);
CREATE INDEX IF NOT EXISTS idx_packets_symbol ON packets(symbol, ts);
CREATE TABLE IF NOT EXISTS snapshots(
    name TEXT NOT NULL,
    ts REAL NOT NULL,
    exchange_ts INTEGER,
    segment TEXT NOT NULL,
    symbol TEXT NOT NULL,
    token TEXT NOT NULL,
    ltp REAL,
    prev_close REAL,
    cum_vol INTEGER,
    total_buy_qty INTEGER,
    total_sell_qty INTEGER,
    best_bid REAL,
    best_ask REAL,
    book TEXT,
    PRIMARY KEY(name, segment, symbol)
);
CREATE TABLE IF NOT EXISTS events(
    ts REAL NOT NULL,
    kind TEXT NOT NULL,
    detail TEXT
);
"""


def _num(value, cast=float):
    try:
        return cast(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def packet_fields(m) -> dict:
    """The fields of one Neo message that matter in pre-open; the book as [[price, qty, orders], ...]."""
    side = lambda levels: [[_num(x.price), _num(x.quantity, int), _num(getattr(x, "orders", None), int)] for x in levels or []]
    bids, asks = side(getattr(m, "buy", None)), side(getattr(m, "sell", None))
    return {
        "exchange_ts": _num(getattr(m, "last_update_time", None), int),
        "ltp": _num(getattr(m, "last_traded_price", None)),
        "prev_close": _num(getattr(m, "close_price", None)),
        "cum_vol": _num(getattr(m, "volume_traded_today", None), int),
        "total_buy_qty": _num(getattr(m, "total_buy_quantity", None), int),
        "total_sell_qty": _num(getattr(m, "total_sell_quantity", None), int),
        "best_bid": bids[0][0] if bids else None,
        "best_ask": asks[0][0] if asks else None,
        "book": json.dumps({"bids": bids, "asks": asks}, separators=(",", ":")) if bids or asks else None,
    }


def raw_dump(m) -> bytes | None:
    try:
        data = m.model_dump() if hasattr(m, "model_dump") else vars(m)
        return zlib.compress(json.dumps(data, default=str, separators=(",", ":")).encode(), 6)
    except Exception:  # noqa: BLE001 - the raw copy is a bonus, never a reason to lose the packet
        return None


class PreopenFeed(kotak_recorder.FullDepthKotakFeed):
    """The recorder's Kotak feed with a pre-open window; every packet goes to the queue as fields."""

    BROKER = "Kotak pre-open"

    def __init__(self, client, token_to_info, tick_queue, start_ts: float, end_ts: float):
        super().__init__(client, token_to_info, tick_queue)
        self._window = (start_ts, end_ts)
        # The watchdog reopens a dead socket but never reconnects for silence: pre-open can be quiet.
        self._open_ts, self._close_ts = end_ts + 1, end_ts + 60
        self._last_sig: dict = {}
        self._last_store: dict = {}

    def in_market(self, ts: float) -> bool:
        return self._window[0] <= ts <= self._window[1]

    def _on_message(self, m):
        ts = time.time()
        if not self.in_market(ts) or m.type not in ("scrip", "index"):
            return
        key = self._resolve(m)
        if key is None:
            return
        self.last_tick_ts = ts
        fields = packet_fields(m)
        sig = tuple(fields[k] for k in ("ltp", "cum_vol", "total_buy_qty", "total_sell_qty", "book"))
        if sig == self._last_sig.get(key):
            return
        self._last_sig[key] = sig
        store = ts - self._last_store.get(key, 0.0) >= MIN_GAP_SEC
        if store:
            self._last_store[key] = ts
        self._enqueue({"type": "PKT", "ts": ts, "key": key, "fields": fields, "store": store,
                       "raw": raw_dump(m) if store else None})


class PreopenWriter:
    def __init__(self, path: Path, token_to_info: dict):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path, timeout=10)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(SCHEMA)
        self.info = token_to_info
        self.latest: dict = {}
        self.buf: list = []
        self.rows = 0
        self.packets = 0
        self.last_flush = time.monotonic()

    def add(self, ev: dict) -> None:
        if ev.get("type") != "PKT":
            self.conn.execute("INSERT INTO events VALUES(?,?,?)", (ev.get("ts", time.time()), ev.get("type", "?"),
                                                                    json.dumps({k: v for k, v in ev.items() if k not in ("type", "ts")})))
            self.conn.commit()
            return
        self.packets += 1
        self.latest[ev["key"]] = (ev["ts"], ev["fields"])
        if ev["store"] and self.rows < MAX_ROWS:
            info, f = self.info[ev["key"]], ev["fields"]
            self.buf.append((ev["ts"], f["exchange_ts"], info["segment"], info["symbol"], info["token"], f["ltp"],
                             f["cum_vol"], f["total_buy_qty"], f["total_sell_qty"], f["best_bid"], f["best_ask"],
                             f["book"], ev["raw"]))
            self.rows += 1
        if len(self.buf) >= 1000 or time.monotonic() - self.last_flush >= 2:
            self.flush()

    def flush(self) -> None:
        if self.buf:
            self.conn.executemany(f"INSERT INTO packets VALUES({','.join('?' * 13)})", self.buf)
            self.conn.commit()
            self.buf = []
        self.last_flush = time.monotonic()

    def snapshot(self, name: str) -> int:
        self.flush()
        rows = []
        for key, (ts, f) in self.latest.items():
            info = self.info[key]
            rows.append((name, ts, f["exchange_ts"], info["segment"], info["symbol"], info["token"], f["ltp"],
                         f["prev_close"], f["cum_vol"], f["total_buy_qty"], f["total_sell_qty"], f["best_bid"],
                         f["best_ask"], f["book"]))
        self.conn.executemany(f"INSERT OR REPLACE INTO snapshots VALUES({','.join('?' * 14)})", rows)
        self.conn.commit()
        return len(rows)

    def close(self) -> None:
        self.flush()
        self.conn.close()


def main() -> int:
    today = now().date()
    if not is_trading_day(config.DATA_DIR, today):
        print("Not an NSE trading day; no pre-open.")
        return 0
    start_ts, entry_end_ts, end_ts = today_ts(START), today_ts(ORDER_ENTRY_END), today_ts(END)
    if time.time() >= end_ts:
        print(f"Pre-open is over ({END}); nothing to record.")
        return 0
    client = kotak_recorder.get_authenticated_client()
    rows = kotak_recorder._fetch_rows(client, recording_symbols(), today)
    rows = [r for r in rows if r[1] != "OPT"]
    token_to_info, _ = build_maps(rows)
    print(f"[PREOPEN] {len(token_to_info)} instruments, window {START}-{END}, order entry ends {ORDER_ENTRY_END}")
    path = OUT_DIR / f"kotak_preopen_{today:%Y-%m-%d}.db"
    writer = PreopenWriter(path, token_to_info)
    q: queue.Queue = queue.Queue(maxsize=config.QUEUE_MAX)
    feed = PreopenFeed(client, token_to_info, q, start_ts, end_ts)
    stop = threading.Event()

    def halt(*_):
        stop.set()
        feed._stop.set()

    signal.signal(signal.SIGINT, halt)
    signal.signal(signal.SIGTERM, halt)
    entry_done = False
    last_log = time.monotonic()
    try:
        feed.start()
        writer.add({"type": "CONNECT", "ts": time.time()})
        while not stop.is_set() and not feed._stop.is_set() and time.time() < end_ts:
            try:
                writer.add(q.get(timeout=1))
            except queue.Empty:
                writer.flush()
            if not entry_done and time.time() >= entry_end_ts:
                entry_done = True
                print(f"[PREOPEN] order_entry snapshot: {writer.snapshot('order_entry')} instruments")
            if time.monotonic() - last_log >= 30:
                last_log = time.monotonic()
                print(f"[{now():%H:%M:%S}] packets {writer.packets:,} stored {writer.rows:,} "
                      f"instruments {len(writer.latest)} queue {q.qsize()}")
    finally:
        feed.stop()
        while True:
            try:
                writer.add(q.get_nowait())
            except queue.Empty:
                break
        n = writer.snapshot("end")
        writer.add({"type": "SESSION_END", "ts": time.time()})
        print(f"[PREOPEN] saved {writer.rows:,} packets of {writer.packets:,} changed, end snapshot {n} -> {path}")
        writer.close()
    if feed.fatal_error:
        print(f"[PREOPEN] feed error: {feed.fatal_error}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
