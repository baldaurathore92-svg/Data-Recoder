"""Shared part of the pre-open recorders (kotak_preopen.py, icici_preopen.py).

NSE's pre-open: orders are entered 09:00-09:08, matched at the equilibrium price about 09:08, and
09:08-09:15 is the buffer before the normal open. The session recorders keep only 09:15 onwards,
because pre-open packets carry the previous day's cumulative volume. A pre-open recorder runs beside
its session recorder, with its own socket, and never touches the recorder's files or cache.

Output: full_depth_data/<broker>/preopen/<broker>_preopen_YYYY-MM-DD.db (PREOPEN_DIR)
- packets: a changed packet of an instrument, at most one per PREOPEN_MIN_GAP_SEC (1 s); the raw
  broker message is kept (zlib JSON), because what the broker sends in pre-open is what this finds out.
- snapshots: the last state of every instrument at 09:08:00 (end of order entry, "order_entry") and at
  the end ("end"): ltp (the equilibrium price during pre-open), total buy and sell quantity, book.
- events: connect, disconnect and reconnect.

Window: PREOPEN_START (08:59) to PREOPEN_END (09:15); PREOPEN_ORDER_ENTRY_END (09:08).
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
from typing import Callable

from nse_calendar import is_trading_day
from recorder_common import BASE, LOGIN_REJECTED_EXIT, LoginRejected, build_maps, config, now, today_ts

START = os.getenv("PREOPEN_START", "08:59")
ORDER_ENTRY_END = os.getenv("PREOPEN_ORDER_ENTRY_END", "09:08")
END = os.getenv("PREOPEN_END", "09:15")
MIN_GAP_SEC = float(os.getenv("PREOPEN_MIN_GAP_SEC", "1"))
MAX_ROWS = int(os.getenv("PREOPEN_MAX_ROWS", "400000"))  # about 150 MB; past it only snapshots are kept
FIELDS = ("exchange_ts", "ltp", "prev_close", "cum_vol", "total_buy_qty", "total_sell_qty", "best_bid", "best_ask", "book")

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


def num(value, cast=float):
    try:
        return cast(value) if value is not None and value != "" else None
    except (TypeError, ValueError):
        return None


def book_json(bids: list, asks: list) -> str | None:
    """The book as {"bids": [[price, qty, orders], ...], "asks": [...]}; None when both sides are empty."""
    return json.dumps({"bids": bids, "asks": asks}, separators=(",", ":")) if bids or asks else None


def raw_dump(data) -> bytes | None:
    try:
        return zlib.compress(json.dumps(data, default=str, separators=(",", ":")).encode(), 6)
    except Exception:  # noqa: BLE001 - the raw copy is a bonus, never a reason to lose the packet
        return None


class PreopenMixin:
    """Put before the broker feed class: a pre-open window, and `offer()` for each packet's fields."""

    def __init__(self, client, token_to_info, tick_queue, start_ts: float, end_ts: float):
        super().__init__(client, token_to_info, tick_queue)
        self._window = (start_ts, end_ts)
        # The watchdog reopens a dead socket but never reconnects for silence: pre-open can be quiet.
        self._open_ts, self._close_ts = end_ts + 1, end_ts + 60
        self._last_sig: dict = {}
        self._last_store: dict = {}

    def in_market(self, ts: float) -> bool:
        return self._window[0] <= ts <= self._window[1]

    def offer(self, key: str, ts: float, fields: dict, raw=None) -> None:
        """Queue the fields of a changed packet; `raw` (a JSON-able object or a callable) is kept with
        the stored ones."""
        self.last_tick_ts = ts
        sig = tuple(fields.get(k) for k in ("ltp", "cum_vol", "total_buy_qty", "total_sell_qty", "book"))
        if sig == self._last_sig.get(key):
            return
        self._last_sig[key] = sig
        store = ts - self._last_store.get(key, 0.0) >= MIN_GAP_SEC
        if store:
            self._last_store[key] = ts
        blob = raw_dump(raw() if callable(raw) else raw) if store and raw is not None else None
        self._enqueue({"type": "PKT", "ts": ts, "key": key, "fields": fields, "store": store, "raw": blob})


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
            detail = {k: v for k, v in ev.items() if k not in ("type", "ts")}
            self.conn.execute("INSERT INTO events VALUES(?,?,?)", (ev.get("ts", time.time()), ev.get("type", "?"), json.dumps(detail)))
            self.conn.commit()
            return
        self.packets += 1
        self.latest[ev["key"]] = (ev["ts"], ev["fields"])
        if ev["store"] and self.rows < MAX_ROWS:
            info, f = self.info[ev["key"]], ev["fields"]
            self.buf.append((ev["ts"], f.get("exchange_ts"), info["segment"], info["symbol"], info["token"], f.get("ltp"),
                             f.get("cum_vol"), f.get("total_buy_qty"), f.get("total_sell_qty"), f.get("best_bid"),
                             f.get("best_ask"), f.get("book"), ev["raw"]))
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
            rows.append((name, ts, f.get("exchange_ts"), info["segment"], info["symbol"], info["token"], f.get("ltp"),
                         f.get("prev_close"), f.get("cum_vol"), f.get("total_buy_qty"), f.get("total_sell_qty"),
                         f.get("best_bid"), f.get("best_ask"), f.get("book")))
        self.conn.executemany(f"INSERT OR REPLACE INTO snapshots VALUES({','.join('?' * 14)})", rows)
        self.conn.commit()
        return len(rows)

    def close(self) -> None:
        self.flush()
        self.conn.close()


def run_preopen(
    source: str,
    get_client: Callable[[], object],
    fetch_rows: Callable[[object, object], list],
    feed_class: type,
) -> int:
    """Record today's pre-open of `source` (kotak, icici); 0 on success or a non-trading day, 78 when
    the broker refused the login (systemd does not restart it), 1 on a feed error."""
    today = now().date()
    if not is_trading_day(config.DATA_DIR, today):
        print("Not an NSE trading day; no pre-open.")
        return 0
    start_ts, entry_end_ts, end_ts = today_ts(START), today_ts(ORDER_ENTRY_END), today_ts(END)
    if time.time() >= end_ts:
        print(f"Pre-open is over ({END}); nothing to record.")
        return 0
    try:
        client = get_client()
    except LoginRejected as exc:
        print(f"[AUTH] {exc}")
        return LOGIN_REJECTED_EXIT
    rows = [r for r in fetch_rows(client, today) if r[1] != "OPT"]
    token_to_info, _ = build_maps(rows)
    print(f"[PREOPEN] {source}: {len(token_to_info)} instruments, window {START}-{END}, order entry ends {ORDER_ENTRY_END}")
    out_dir = Path(os.getenv("PREOPEN_DIR", BASE / "full_depth_data" / source / "preopen"))
    path = out_dir / f"{source}_preopen_{today:%Y-%m-%d}.db"
    writer = PreopenWriter(path, token_to_info)
    q: queue.Queue = queue.Queue(maxsize=config.QUEUE_MAX)
    feed = feed_class(client, token_to_info, q, start_ts, end_ts)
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
    except LoginRejected as exc:
        print(f"[AUTH] {exc}")
        return LOGIN_REJECTED_EXIT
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
