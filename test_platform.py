#!/usr/bin/env python3
"""Offline tests for the Data-Recorder platform.

Covers FullDepthWriter storage and malformed input, one-minute depth summaries, crash recovery,
last traded quantity and circuit limits, Parquet export and finalize, archiving, the HTTP API and
snapshots, the Kotak, Angel and OpenAlgo recorders, the NSE EOD loader, the historical downloader
(history_common with its Upstox and Angel One modules) and Telegram updates. Run with
`pytest -q test_platform.py`. No network access or broker login is needed: broker feeds and HTTP
calls are faked, and files are written under pytest's tmp_path.
"""

import argparse
import bisect
import csv
import dataclasses
import datetime as dt
import gc
import gzip
import hashlib
import importlib
import io
import json
import logging
import math
import os
import pwd
import queue
import sqlite3
import struct
import ssl
import sys
import threading
import time
import zlib
import urllib.error as _urlerr
import urllib.parse as _urlparse
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

import angelone_history as ah
import data_server
import eod_loader
import history_common as hc
import kotak_history as kh
import recorder_common
import upstox_history as uh
from data_server import (
    SUMMARY_FIELDS,
    SUMMARY_IDLE_GRACE_SEC,
    FullDepthWriter,
    MinuteAggregator,
    _verified_archive,
    archive_old,
    book_metrics,
    digest,
    export_table,
    finalize,
    finalize_pending,
    is_listed_holiday,
    make_depth,
    normalize_levels,
    require_verified,
    sha256,
    summary_closed_before,
    validate_book,
)

# The recorder modules (kotak_recorder, angel_recorder, openalgo) are imported inside the tests
# that use them: they load broker SDKs and run setup code (dotenv, SDK log silencing) on import.
# Tests that need data_server to re-read environment settings import it as `api` and reload it.

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
REAL_FETCH_FO = eod_loader.fetch_fo
REAL_FETCH_CORPORATE_ACTIONS = eod_loader.fetch_corporate_actions


def _cash_row(day, symbol="TCS", series="EQ"):
    """One bhavcopy row in eod_bhavcopy column order."""
    iso = day if isinstance(day, str) else day.isoformat()
    return (iso, symbol, series, 1.4, 1, 2, 0.5, 1.5, 1.5, 1.2, 10, 0.12, 3, 5, 50.0)


def _fo_legs(day):
    expiry = (day + dt.timedelta(days=30)).isoformat()
    return [("TCS", "STF", expiry, 1.6, 1.5, 100, 5), ("NIFTY", "IDF", expiry, 101.0, 100.0, 900, -10)]


def _make_eod_db(path, days, fo_days=None, ca_months=()):
    """An eod.db in the loader's schema: one EQ row per cash day, one stock and one index future per F&O
    day, and corporate-action months marked as read."""
    conn = sqlite3.connect(path)
    conn.executescript(eod_loader.SCHEMA)
    for day in days:
        conn.execute("INSERT INTO eod_bhavcopy VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", _cash_row(day, "SBIN"))
        conn.execute("INSERT INTO eod_sessions VALUES(?,1,1,1,1)", (day,))
    for day in days if fo_days is None else fo_days:
        rows = eod_loader.fo_rows(dt.date.fromisoformat(day), _fo_legs(dt.date.fromisoformat(day)))
        conn.executemany("INSERT INTO fo_futures VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        conn.execute("INSERT INTO fo_sessions VALUES(?,2,1,1,1)", (day,))
    for month, synced_ts in ca_months:
        conn.execute("INSERT INTO corp_action_months VALUES(?,?)", (month, synced_ts))
    conn.commit()
    conn.close()


@pytest.fixture(autouse=True)
def _offline_eod_extras(monkeypatch):
    """EOD sync tests mock the cash file; the F&O file and NSE's corporate actions answer offline."""
    monkeypatch.setattr(eod_loader, "fetch_fo", lambda day, probe=False: _fo_legs(day))
    monkeypatch.setattr(eod_loader, "fetch_corporate_actions", lambda first, last: [])
    monkeypatch.setattr(eod_loader, "MIN_FO_STOCKS", 1)


# --- Helpers ---


def event(ts, cum, ask=100.1, valid=True):
    """Build a CASH tick for symbol X with a one-level book; valid=False marks the book invalid."""
    d = make_depth(
        receive_ts=ts,
        exchange_ts=ts,
        segment="CASH",
        symbol="X",
        token="1",
        sequence_number=int(ts * 10),
        bids=[{"price": 100, "quantity": 100, "orders": 2}],
        asks=[{"price": ask, "quantity": 100, "orders": 2}],
    )
    if not valid:
        d["book_valid"] = 0
    return {
        "type": "TICK",
        "ts": ts,
        "segment": "CASH",
        "symbol": "X",
        "ltp": 100.1,
        "cum_vol": cum,
        "atp": 100,
        "best_bid": 100,
        "best_ask": ask,
        "oi": 0,
        "prev_close": 99,
        "day_high": 101,
        "day_low": 98,
        "_depth": d,
    }


def _sym_event(ts, symbol, cum, ask=100.05):
    """Build a CASH tick with a one-level book for the given symbol."""
    d = make_depth(
        receive_ts=ts,
        exchange_ts=ts,
        segment="CASH",
        symbol=symbol,
        token=symbol,
        sequence_number=int(ts * 10),
        bids=[{"price": 100, "quantity": 10, "orders": 1}],
        asks=[{"price": ask, "quantity": 10, "orders": 1}],
    )
    return {
        "type": "TICK",
        "ts": ts,
        "segment": "CASH",
        "symbol": symbol,
        "ltp": 100,
        "cum_vol": cum,
        "atp": 100,
        "best_bid": 100,
        "best_ask": ask,
        "oi": 0,
        "prev_close": 99,
        "day_high": 101,
        "day_low": 99,
        "_depth": d,
    }


def _band_tick(ts, symbol="SBIN", segment="CASH", upper=None, lower=None, ltq=None, ltp=100.0):
    """Build a tick without depth; circuit limits and last traded quantity are set only when given."""
    ev = {
        "type": "TICK",
        "ts": ts,
        "segment": segment,
        "symbol": symbol,
        "ltp": ltp,
        "cum_vol": int(ts),
        "atp": ltp,
        "best_bid": ltp - 0.05,
        "best_ask": ltp + 0.05,
        "oi": 0,
        "prev_close": 99,
        "day_high": 101,
        "day_low": 98,
    }
    if upper is not None or lower is not None:
        ev["upper_circuit"], ev["lower_circuit"] = upper, lower
    if ltq is not None:
        ev["last_traded_qty"] = ltq
    return ev


# --- Depth And Writer Storage ---


def test_depth_normalization_dict_and_object():
    bids = [SimpleNamespace(price=100 - i * 0.05, quantity=10 + i, orders=2 + i) for i in range(5)]
    asks = [{"price": 100.05 + i * 0.05, "quantity": 20 + i, "no of orders": 3 + i} for i in range(5)]
    b = normalize_levels(bids)
    a = normalize_levels(asks)
    assert len(b) == len(a) == 5
    assert b[0] == {"price": 100.0, "qty": 10, "orders": 2}
    assert a[4]["orders"] == 7
    assert validate_book(b, a)
    assert not validate_book(list(reversed(b)), a)
    bad = [dict(b[0], qty=-1)] + b[1:]
    assert not validate_book(bad, a)
    bad_price = [dict(b[0], price=-1)] + b[1:]
    assert not validate_book(bad_price, a)
    d = make_depth(
        receive_ts=1,
        exchange_ts=None,
        segment="CASH",
        symbol="X",
        token="1",
        sequence_number=1,
        bids=b,
        asks=a,
        total_buy_qty=-1,
        total_sell_qty=10,
    )
    assert d["book_valid"] == 0


def test_tick_and_depth_share_event_id(tmp_path):
    path = tmp_path / "angel_full_2026-12-25.db"
    w = FullDepthWriter(path, "ANGEL", flush_size=2)
    d = make_depth(
        receive_ts=1000.0,
        exchange_ts=999.5,
        segment="CASH",
        symbol="SBIN",
        token="3045",
        sequence_number=77,
        bids=[{"price": 1092 - i * 0.05, "quantity": 100 + i, "no of orders": i + 1} for i in range(5)],
        asks=[{"price": 1092.05 + i * 0.05, "quantity": 200 + i, "no of orders": i + 2} for i in range(5)],
        total_buy_qty=10000,
        total_sell_qty=12000,
    )
    eid = w.add(
        {
            "type": "TICK",
            "ts": 1000,
            "segment": "CASH",
            "symbol": "SBIN",
            "ltp": 1092,
            "cum_vol": 50,
            "atp": 1090,
            "best_bid": 1092,
            "best_ask": 1092.05,
            "oi": 0,
            "prev_close": 1080,
            "day_high": 1100,
            "day_low": 1070,
            "_depth": d,
        }
    )
    w.add({"type": "DISCONNECT", "ts": 1001, "gap_sec": 16.2})
    w.close()
    c = sqlite3.connect(path)
    assert c.execute("select count(*) from ticks").fetchone()[0] == 1
    row = c.execute(
        "select event_id,bid_price_1,bid_qty_1,bid_orders_1,ask_price_5,book_valid from depth5"
    ).fetchone()
    assert row == (eid, 1092.0, 100, 1, 1092.25, 1)
    assert c.execute("select count(*) from depth_summary_1m").fetchone()[0] == 1
    summary = c.execute(
        "select packet_count,depth_packet_count,open,close,bid_value_top5_time_avg from depth_summary_1m"
    ).fetchone()
    assert summary[0:4] == (1, 1, 1092.0, 1092.0)
    assert summary[4] > 0
    assert c.execute("select event_type from feed_events").fetchone()[0] == "DISCONNECT"
    meta = c.execute("select source,tick_count,depth_count from session_meta").fetchone()
    assert meta == ("ANGEL", 1, 1)


def test_invalid_crossed_book_is_stored_but_not_reused_for_metrics(tmp_path):
    p = tmp_path / "crossed.db"
    writer = FullDepthWriter(p, "TEST", flush_size=1)
    writer.add(event(61, 100, ask=100.10))
    crossed = event(70, 110, ask=99.90)
    assert crossed["_depth"]["book_valid"] == 0
    writer.add(crossed)
    writer.add(event(80, 120, ask=100.20))
    writer.close()

    conn = sqlite3.connect(p)
    raw = conn.execute("SELECT bid_price_1,ask_price_1,book_valid FROM depth5 WHERE event_id=2").fetchone()
    summary = conn.execute(
        "SELECT invalid_book_count,ask_update_count,ask_refill_candidate_count,"
        "estimated_buy_aggressor_volume,estimated_sell_aggressor_volume "
        "FROM depth_summary_1m"
    ).fetchone()
    conn.close()
    assert raw == (100.0, 99.9, 0)
    assert summary == (1, 0, 0, 10, 0)  # event 3 is not classified against the crossed quote


# --- Malformed Input ---


def _level(price, qty=10, orders=1):
    return {"price": price, "qty": qty, "orders": orders}


def test_validate_book_rejects_non_finite_gaps_and_sized_empty_levels():
    ok_bids = [_level(100.0), _level(99.95), _level(0, 0, 0), _level(0, 0, 0), _level(0, 0, 0)]
    ok_asks = [_level(100.05), _level(100.1), _level(0, 0, 0), _level(0, 0, 0), _level(0, 0, 0)]
    assert validate_book(ok_bids, ok_asks)
    assert not validate_book([_level(100.0), _level(float("nan"))], ok_asks)
    assert not validate_book(ok_bids, [_level(100.05), _level(float("inf"))])
    assert not validate_book([_level(0, 500, 3), _level(100.0)], ok_asks)  # size on an empty level
    assert not validate_book([_level(0, 0, 0), _level(99.0)], ok_asks)  # empty level above a filled one


def test_writer_rejects_unstorable_numbers_without_blocking_later_flushes(tmp_path):
    p = tmp_path / "openalgo_full_2026-01-05.db"
    w = FullDepthWriter(p, "OPENALGO", flush_size=1)
    assert w.add(_band_tick(1, ltp=float("nan"))) is None
    bad_volume = _band_tick(2)
    bad_volume["cum_vol"] = 2**70
    assert w.add(bad_volume) is None
    with_bad_depth = _band_tick(3)
    with_bad_depth["_depth"] = make_depth(
        receive_ts=3,
        exchange_ts=None,
        segment="CASH",
        symbol="SBIN",
        token="1",
        sequence_number=1,
        bids=[{"price": 100, "quantity": 2**70, "orders": 1}],
        asks=[{"price": 100.1, "quantity": 1, "orders": 1}],
    )
    eid = w.add(with_bad_depth)
    good = w.add(_band_tick(4))
    w.close()
    conn = sqlite3.connect(p)
    assert [r[0] for r in conn.execute("SELECT id FROM ticks ORDER BY id")] == [eid, good] == [1, 2]
    assert conn.execute("SELECT COUNT(*) FROM depth5").fetchone()[0] == 0
    warnings = [r[0] for r in conn.execute("SELECT message FROM feed_events WHERE event_type='FEED_WARNING'")]
    conn.close()
    assert len(warnings) == 3 and "tick stored without depth" in warnings[2]


def test_writer_refuses_non_positive_ltp_and_negative_volume_or_oi(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    negative_volume, negative_oi = _band_tick(2), _band_tick(3)
    negative_volume["cum_vol"], negative_oi["oi"] = -10, -5
    for bad in (_band_tick(1, ltp=-5.0), _band_tick(1.5, ltp=0.0), negative_volume, negative_oi):
        assert w.add(bad) is None
    good = w.add(_band_tick(4))
    w.close()
    conn = sqlite3.connect(p)
    assert [r[0] for r in conn.execute("SELECT id FROM ticks")] == [good]
    assert conn.execute("SELECT COUNT(*) FROM feed_events WHERE event_type='FEED_WARNING'").fetchone()[0] == 4
    conn.close()


def test_writer_keeps_tick_with_unusable_optional_price_and_counts_all_rejections(tmp_path):
    p = tmp_path / "openalgo_full_2026-01-05.db"
    w = FullDepthWriter(p, "OPENALGO", flush_size=1)
    odd = _band_tick(1)
    odd["atp"], odd["day_high"] = float("nan"), float("inf")
    kept = w.add(odd)
    bad = _band_tick(2)
    bad["cum_vol"] = float("inf")
    assert w.add(bad) is None  # no exception: the packet is skipped
    for n in range(25):
        w.add(_band_tick(3 + n, ltp=float("nan")))
    w.close()
    conn = sqlite3.connect(p)
    assert conn.execute("SELECT id,atp,day_high,ltp FROM ticks").fetchall() == [(kept, 0.0, 0.0, 100.0)]
    messages = [r[0] for r in conn.execute("SELECT message FROM feed_events WHERE event_type='FEED_WARNING'")]
    conn.close()
    assert "atp, day_high not a storable number; stored as 0" in messages[0]
    assert len(messages) == 21 and messages[-1].startswith("27 malformed packets in this run (26 not stored)")


def test_receive_time_and_depth_metadata_must_be_storable(tmp_path):
    p = tmp_path / "x.db"
    w = FullDepthWriter(p, "OPENALGO", flush_size=1)
    assert w.add(_band_tick(1e300)) is None  # would overflow the minute arithmetic
    d = make_depth(
        receive_ts=5,
        exchange_ts="not-a-time",
        segment="CASH",
        symbol="SBIN",
        token="1",
        sequence_number="x",
        bids=[{"price": 100, "quantity": 1, "orders": 1}],
        asks=[{"price": 100.1, "quantity": 1, "orders": 1}],
        total_buy_qty=float("nan"),
    )
    assert (d["exchange_ts"], d["sequence_number"], d["total_buy_qty"]) == (None, None, None)
    tick = _band_tick(5)
    tick["_depth"] = d
    assert w.add(tick) == 1
    w.close()
    assert sqlite3.connect(p).execute("SELECT COUNT(*) FROM depth5").fetchone()[0] == 1


def test_lock_words_need_the_account_and_bad_depth_levels_do_not_drop_ticks(tmp_path):
    import kotak_recorder

    assert not recorder_common.credential_error("Your request is blocked temporarily by firewall")
    assert recorder_common.credential_error("User account blocked after 3 attempts")
    levels = normalize_levels([{"price": 100, "quantity": "12.5x", "orders": 1}])
    assert levels[0]["price"] != levels[0]["price"]  # NaN marks the unusable level
    d = make_depth(
        receive_ts=1,
        exchange_ts=None,
        segment="CASH",
        symbol="SBIN",
        token="1",
        sequence_number=1,
        bids=[{"price": 100, "quantity": "bad", "orders": 1}],
        asks=[{"price": 100.1, "quantity": 1, "orders": 1}],
    )
    assert d["book_valid"] == 0
    w = FullDepthWriter(tmp_path / "x.db", "KOTAK", flush_size=1)
    tick = _band_tick(5)
    tick["_depth"] = d
    assert w.add(tick) == 1
    w.close()
    conn = sqlite3.connect(tmp_path / "x.db")
    assert conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM depth5").fetchone()[0] == 0
    conn.close()


# --- One-Minute Summaries ---


def ev(ts, ltp, cum, ask):
    """Build a CASH tick for symbol X with the given last price; bid is fixed at 100."""
    d = make_depth(
        receive_ts=ts,
        exchange_ts=ts,
        segment="CASH",
        symbol="X",
        token="1",
        sequence_number=int(ts),
        bids=[{"price": 100, "quantity": 100, "orders": 2}],
        asks=[{"price": ask, "quantity": 100, "orders": 2}],
    )
    return {
        "type": "TICK",
        "ts": ts,
        "segment": "CASH",
        "symbol": "X",
        "ltp": ltp,
        "cum_vol": cum,
        "atp": 100,
        "best_bid": 100,
        "best_ask": ask,
        "oi": 0,
        "prev_close": 99,
        "day_high": 101,
        "day_low": 98,
        "_depth": d,
    }


def test_time_weighted_spread_and_estimated_aggressor():
    a = MinuteAggregator()
    assert a.add(1, ev(60, 100, 100, 100.1)) == []
    assert a.add(2, ev(70, 100.1, 110, 100.2)) == []
    rows = a.add(3, ev(120, 100.2, 120, 100.3))
    assert len(rows) == 1
    x = dict(zip(SUMMARY_FIELDS, rows[0]))
    s1 = book_metrics(ev(60, 100, 100, 100.1)["_depth"])["spread"]
    s2 = book_metrics(ev(70, 100.1, 110, 100.2)["_depth"])["spread"]
    assert x["observed_seconds"] == 60
    assert x["spread_bps_time_avg"] == pytest.approx((s1 * 10 + s2 * 50) / 60)
    assert x["estimated_buy_aggressor_volume"] == 10
    assert x["packet_count"] == x["depth_packet_count"] == 2
    assert x["missing_data_flag"] == 0


def test_invalid_depth_not_in_time_weighted_book(tmp_path):
    p = tmp_path / "y.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=99)
    w.add(event(61, 100))
    w.add(event(70, 110, valid=False))
    w.add(event(120, 120))
    w.close()
    c = sqlite3.connect(p)
    observed, invalid = c.execute(
        "select observed_seconds,invalid_book_count from depth_summary_1m order by minute_ts limit 1"
    ).fetchone()
    assert observed == 9 and invalid == 1  # valid quote only from second 61 through second 70
    c.close()


def test_depthless_ticks_cannot_reactivate_crossed_quote(tmp_path):
    p = tmp_path / "invalid-reactivation.db"
    writer = FullDepthWriter(p, "KOTAK", flush_size=1)
    writer.add(event(61, 100, ask=100.10))
    writer.add(event(70, 110, ask=99.90))  # crossed; its volume is classified against the last valid quote
    for ts, volume in ((75, 120), (80, 130)):
        partial = event(ts, volume, ask=99.90)
        partial.pop("_depth")
        writer.add(partial)
    writer.close()
    conn = sqlite3.connect(p)
    row = conn.execute(
        "SELECT estimated_buy_aggressor_volume,estimated_sell_aggressor_volume " "FROM depth_summary_1m"
    ).fetchone()
    conn.close()
    assert row == (10, 0)


def test_one_sided_depth_cannot_reactivate_invalid_quote(tmp_path):
    p = tmp_path / "one-sided.db"
    writer = FullDepthWriter(p, "ANGEL", flush_size=1)
    writer.add(event(61, 100, ask=100.10))
    writer.add(event(70, 110, ask=99.90))
    one_sided = event(75, 120, ask=99.90)
    one_sided["_depth"] = make_depth(
        receive_ts=75,
        exchange_ts=75,
        segment="CASH",
        symbol="X",
        token="1",
        sequence_number=75,
        bids=[{"price": 100, "quantity": 100, "orders": 2}],
        asks=[],
    )
    assert one_sided["_depth"]["book_valid"] == 0
    writer.add(one_sided)
    depthless = event(80, 130, ask=99.90)
    depthless.pop("_depth")
    writer.add(depthless)
    writer.close()
    conn = sqlite3.connect(p)
    row = conn.execute(
        "SELECT estimated_buy_aggressor_volume,estimated_sell_aggressor_volume " "FROM depth_summary_1m"
    ).fetchone()
    conn.close()
    assert row == (10, 0)


def test_disconnect_after_minute_boundary_clears_old_book_baseline():
    aggregator = MinuteAggregator()
    aggregator.add(1, event(50, 100, ask=100.10))
    closed = aggregator.pause(121)
    assert len(closed) == 1
    aggregator.add(2, event(130, 120, ask=100.20))
    row = dict(zip(SUMMARY_FIELDS, aggregator.flush(180)[0]))
    assert row["ask_update_count"] == 0
    assert row["ask_refill_candidate_count"] == 0
    assert row["estimated_buy_aggressor_volume"] == 0
    assert row["estimated_sell_aggressor_volume"] == 0


def test_index_minutes_are_not_flagged_missing_for_lack_of_depth():
    a = MinuteAggregator()
    for ts in (61, 80, 100):
        a.add(
            int(ts),
            {
                "type": "TICK",
                "ts": ts,
                "segment": "INDEX",
                "symbol": "NIFTY 50",
                "ltp": 25000,
                "cum_vol": 0,
                "atp": 0,
                "best_bid": 0,
                "best_ask": 0,
                "oi": 0,
                "prev_close": 1,
                "day_high": 1,
                "day_low": 1,
            },
        )
    row = dict(zip(SUMMARY_FIELDS, a.flush(120)[0]))
    assert row["missing_data_flag"] == 0


def test_merge_summary_keeps_null_low_when_both_parts_have_none():
    from data_server import merge_summary

    base = {name: 0 for name in SUMMARY_FIELDS}
    base.update(
        minute_ts=60,
        segment="CASH",
        symbol="X",
        first_event_id=1,
        last_event_id=1,
        observed_seconds=1.0,
        high=None,
        low=None,
    )
    row = tuple(base[name] for name in SUMMARY_FIELDS)
    merged = dict(zip(SUMMARY_FIELDS, merge_summary(row, row)))
    assert merged["low"] is None and merged["high"] is None and merged["missing_data_flag"] == 1


def test_minute_publishes_every_symbol_together_below_watermark(tmp_path):
    p = tmp_path / "wm.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_sym_event(61, "AAA", 1))
    w.add(_sym_event(62, "ZZZ", 1))
    w.add(_sym_event(121, "ZZZ", 2))  # first minute-120 packet closes minute 60 for all symbols
    c = sqlite3.connect(p)
    assert summary_closed_before(c) == 120
    assert c.execute("select symbol from depth_summary_1m where minute_ts=60 order by 1").fetchall() == [
        ("AAA",),
        ("ZZZ",),
    ]
    w.add(_sym_event(125, "AAA", 2))
    assert c.execute("select count(*) from depth_summary_1m where minute_ts=60").fetchone()[0] == 2
    c.close()
    w.close()


def test_minute_closed_by_a_disconnect_is_published(tmp_path):
    p = tmp_path / "gap.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=100)
    w.add(_sym_event(61, "AAA", 1))
    w.add({"type": "DISCONNECT", "ts": 130.0, "message": "socket closed"})  # closes minute 60
    w.close()  # end of day with no packet after the gap
    c = sqlite3.connect(p)
    assert summary_closed_before(c) >= 120
    assert c.execute("select count(*) from depth_summary_1m where minute_ts=60").fetchone()[0] == 1
    c.close()


def test_pause_before_the_last_packet_never_counts_seconds_twice():
    agg = MinuteAggregator()
    agg.add(1, _sym_event(960, "X", 10))
    agg.add(2, _sym_event(1000, "X", 10))
    agg.pause(970.0)  # a gap stamped before the last packet (receive clock stepped back)
    agg.add(3, _sym_event(975, "X", 10))
    row = dict(zip(SUMMARY_FIELDS, agg.flush(1020.0)[0]))
    assert row["observed_seconds"] <= 60  # a minute never has more than 60 observed seconds


def test_idle_flush_publishes_ended_minute_without_new_packets(tmp_path):
    p = tmp_path / "idle.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=100)
    w.add(_sym_event(61, "AAA", 1))
    w.idle(now=150)  # inside the 40 s grace window: minute 60 still open
    assert summary_closed_before(w.conn) == 60  # only minutes before 60 are closed
    assert w.conn.execute("select count(*) from depth_summary_1m").fetchone()[0] == 0
    w.idle(now=161)
    assert summary_closed_before(w.conn) == 120
    assert w.conn.execute("select count(*) from depth_summary_1m where minute_ts=60").fetchone()[0] == 1
    w.close()


def test_late_packet_cannot_reopen_published_minute(tmp_path):
    p = tmp_path / "late.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_sym_event(61, "AAA", 1))
    w.add(_sym_event(121, "AAA", 2))
    before = tuple(w.conn.execute("select packet_count from depth_summary_1m where minute_ts=60").fetchone())
    w.add(_sym_event(119, "BBB", 1))  # clock stepped back after minute 60 was published
    w.close()
    c = sqlite3.connect(p)
    assert c.execute("select packet_count from depth_summary_1m where minute_ts=60").fetchone() == before
    # the raw timestamp is kept
    assert c.execute("select ts from ticks where symbol='BBB'").fetchone()[0] == 119
    assert (
        c.execute("select count(*) from depth_summary_1m where minute_ts=60 and symbol='BBB'").fetchone()[0]
        == 0
    )
    c.close()


def test_outage_minute_is_not_published_before_disconnect_is_detected(tmp_path):
    p = tmp_path / "outage.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=100)
    for ts in (61, 70, 80):
        w.add(_sym_event(ts, "AAA", int(ts)))
    w.idle(now=122)  # feed silent; detector has not fired yet
    w.add({"type": "DISCONNECT", "ts": 80})  # detector fires ~20 s after the last tick
    w.add({"type": "RECONNECT", "ts": 140, "gap_sec": 60})
    w.add(_sym_event(141, "AAA", 200))
    w.close()
    c = sqlite3.connect(p)
    observed, missing = c.execute(
        "select observed_seconds,missing_data_flag from depth_summary_1m where minute_ts=60"
    ).fetchone()
    c.close()
    assert missing == 1 and observed == 19  # 61..80 only, not the dead seconds


def test_clamped_packet_cannot_double_count_observed_seconds(tmp_path):
    p = tmp_path / "clamp.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_sym_event(61, "X", 1))
    w.add(_sym_event(121, "X", 2))
    w.add(_sym_event(170, "X", 3))
    w.add(_sym_event(119, "X", 4))  # backward clock step
    w.add(_sym_event(175, "X", 5))
    w.close()
    c = sqlite3.connect(p)
    observed = [r[0] for r in c.execute("select observed_seconds from depth_summary_1m")]
    c.close()
    assert max(observed) <= 60


# --- Crash Recovery And Restart Gaps ---


def test_disconnect_and_restart_merge_same_minute_and_keep_volume_baseline(tmp_path):
    p = tmp_path / "x.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(61, 100))
    w.add({"type": "DISCONNECT", "ts": 65})
    w.add(event(70, 120))
    w.flush()
    # Simulate SIGKILL or power loss: raw rows are committed, the open minute summary is not.
    w.conn.close()
    w.lock.close()
    assert sqlite3.connect(p).execute("select count(*) from depth_summary_1m").fetchone()[0] == 0
    # On restart the writer rebuilds the last two minutes from ticks, depth5 and feed_events,
    # then keeps adding to the same minute.
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(75, 130))
    w.close()
    c = sqlite3.connect(p)
    row = c.execute(
        "select first_event_id,last_event_id,packet_count,volume_delta,spread_bps_packet_p90,missing_data_flag from depth_summary_1m"
    ).fetchone()
    assert row[0:4] == (1, 3, 3, 30)
    assert row[4] == pytest.approx(9.995002498750056)
    assert row[5] == 1  # explicit disconnect marks the minute incomplete
    c.close()


def test_restart_uses_latest_prior_depth_even_if_latest_tick_has_no_depth(tmp_path):
    p = tmp_path / "r.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(50, 100, ask=100.1))
    no_depth = event(55, 105, ask=100.1)
    no_depth.pop("_depth")
    w.add(no_depth)
    w.add(event(130, 120, ask=100.2))
    w.flush()
    w.conn.close()
    w.lock.close()  # hard crash before summary close
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.close()
    c = sqlite3.connect(p)
    row = c.execute(
        "select ask_update_count,ask_refill_candidate_count from depth_summary_1m where minute_ts=120"
    ).fetchone()
    assert row == (1, 0)
    c.close()


def test_disconnect_before_recovery_window_invalidates_prior_depth(tmp_path):
    p = tmp_path / "d.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(50, 100, ask=100.1))
    w.add({"type": "DISCONNECT", "ts": 58})
    w.add(event(130, 120, ask=100.2))
    w.flush()
    w.conn.close()
    w.lock.close()
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.close()
    c = sqlite3.connect(p)
    assert c.execute("select ask_update_count from depth_summary_1m where minute_ts=120").fetchone()[0] == 0
    c.close()


def test_restart_gap_invalidates_precrash_quote_and_marks_summary(tmp_path):
    p = tmp_path / "restart.db"
    writer = FullDepthWriter(p, "ANGEL", flush_size=1)
    writer.add(event(61, 100, ask=100.10))
    writer.flush()
    writer.conn.close()
    writer.lock.close()  # simulate power loss: no graceful close

    writer = FullDepthWriter(p, "ANGEL", flush_size=1)
    depthless = event(70, 120, ask=100.10)
    depthless.pop("_depth")
    writer.add(depthless)
    writer.close()

    conn = sqlite3.connect(p)
    summary = conn.execute(
        "SELECT estimated_buy_aggressor_volume,estimated_sell_aggressor_volume,missing_data_flag "
        "FROM depth_summary_1m"
    ).fetchone()
    restart = conn.execute(
        "SELECT gap_sec FROM feed_events WHERE event_type='RESTART_GAP' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    conn.close()
    assert summary == (0, 0, 1)
    assert restart is not None and restart[0] >= 0


def test_cross_minute_restart_gap_marks_first_new_minute_missing(tmp_path):
    p = tmp_path / "restart-boundary.db"
    writer = FullDepthWriter(p, "KOTAK", flush_size=1)
    writer.add(event(119, 100, ask=100.10))
    writer.flush()
    writer.conn.close()
    writer.lock.close()

    writer = FullDepthWriter(p, "KOTAK", flush_size=1)
    writer.add(event(125, 120, ask=100.20))
    writer.close()
    conn = sqlite3.connect(p)
    row = conn.execute(
        "SELECT observed_seconds,missing_data_flag FROM depth_summary_1m WHERE minute_ts=120"
    ).fetchone()
    conn.close()
    assert row[0] == 55
    assert row[1] == 1


def test_restart_never_rewrites_published_minutes_and_recovers_quiet_symbols(tmp_path):
    p = tmp_path / "restart-immutable.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_sym_event(61, "QUIET", 1))  # quiet symbol: no packets after minute 60
    w.add(_sym_event(62, "BUSY", 1))
    w.add(_sym_event(125, "BUSY", 2))  # publishes minute 60
    for ts in (185, 245, 305):
        w.add(_sym_event(ts, "BUSY", int(ts)))  # minutes 180..300 for BUSY only
    w.flush()
    published = w.conn.execute("select * from depth_summary_1m where minute_ts=60 order by symbol").fetchall()
    w.conn.close()
    w.lock.close()  # hard crash

    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    assert (
        w.conn.execute("select * from depth_summary_1m where minute_ts=60 order by symbol").fetchall()
        == published
    )
    w.close()
    c = sqlite3.connect(p)
    assert (
        c.execute("select count(*) from depth_summary_1m where symbol='BUSY' and minute_ts=300").fetchone()[0]
        == 1
    )
    c.close()


def test_second_restart_does_not_count_outage_as_observed(tmp_path):
    p = tmp_path / "double-restart.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_sym_event(61, "X", 1))
    w.add(_sym_event(70, "X", 2))
    w.flush()
    w.conn.close()
    w.lock.close()  # crash after the 70 s packet
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    gap = w.conn.execute("select ts from feed_events where event_type='RESTART_GAP'").fetchone()[0]
    assert gap == 70  # gap is stamped at its start
    w.conn.close()
    w.lock.close()  # crash again before any new packet
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.close()
    c = sqlite3.connect(p)
    observed, missing = c.execute(
        "select observed_seconds,missing_data_flag from depth_summary_1m where minute_ts=60"
    ).fetchone()
    c.close()
    assert observed == 9 and missing == 1  # only 61..70 observed, not the outage


def test_same_minute_restart_keeps_packets_in_their_minute(tmp_path):
    p = tmp_path / "same-minute.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_sym_event(61, "X", 10))
    w.add(_sym_event(70, "X", 20))
    w.close(publish_open=False)  # fatal mid-session exit
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_sym_event(100, "X", 30))  # systemd restart, same minute
    w.close()
    c = sqlite3.connect(p)
    rows = c.execute(
        "select minute_ts,open,volume_start,volume_end,packet_count from depth_summary_1m order by 1"
    ).fetchall()
    c.close()
    assert rows == [(60, 100.0, 10, 30, 3)]


def test_restart_replays_clamped_packet_received_after_idle_publication(tmp_path):
    p = tmp_path / "angel_full_2026-01-05.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(event(61, 100))
    w.idle(now=180 + SUMMARY_IDLE_GRACE_SEC + 1)  # publishes minutes 60 and 120
    assert w.closed_before == 180
    late = w.add(event(100, 110))  # receive clock stepped back: clamped into open minute 180
    w.flush()
    w.conn.close()
    w.lock.close()  # crash before minute 180 is published
    FullDepthWriter(p, "ANGEL").close()
    row = (
        sqlite3.connect(p)
        .execute("SELECT first_event_id,last_event_id,packet_count FROM depth_summary_1m WHERE minute_ts=180")
        .fetchone()
    )
    assert row == (late, late, 1)


# --- Last Traded Quantity And Circuit Limits ---


def test_ltq_is_stored_per_packet_and_null_when_absent_or_malformed(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    for ts, ltq in (
        (1, 25),
        (2, None),
        (3, 0),
        (4, "abc"),
        (5, 7.0),
        (6, -1),
        (7, 2.5),
        (8, "40"),
        (9, True),
    ):
        w.add(_band_tick(ts, ltq=ltq))
    w.close()
    conn = sqlite3.connect(p)
    rows = [r[0] for r in conn.execute("SELECT last_traded_qty FROM ticks ORDER BY id")]
    decl = {r[1]: (r[2], r[3]) for r in conn.execute("PRAGMA table_info(ticks)")}
    conn.close()
    # 0 is what the broker sent; absent/bad values stay NULL and never repeat the previous packet.
    assert rows == [25, None, 0, None, 7, None, None, 40, None]
    assert decl["last_traded_qty"] == ("INTEGER", 0)


def test_price_bands_store_first_value_and_real_changes_only(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    ids = [
        w.add(_band_tick(1)),  # no band in packet
        w.add(_band_tick(2, upper=0, lower=0)),  # 0 = not sent
        w.add(_band_tick(3, upper=110.0, lower=90.0)),  # session_start
        w.add(_band_tick(4, upper=110.0000001, lower=89.9999999)),  # float noise
        w.add(_band_tick(5, upper=110.0, lower=None)),  # half missing
        w.add(_band_tick(6, upper=121.0, lower=0)),  # half zero
        w.add(_band_tick(7, upper=90.0, lower=110.0)),  # inverted, rejected
        w.add(_band_tick(8, upper=float("nan"), lower=90.0)),  # non-finite
        w.add(_band_tick(9, upper=121.0, lower=99.0)),  # changed
        w.add(_band_tick(10, upper=121.0, lower=99.0)),  # same
        w.add(_band_tick(11, symbol="NIFTY 50", segment="INDEX", upper=1, lower=0.5)),
        w.add(_band_tick(12, segment="FUT", upper=125.0, lower=95.0)),  # own key per segment
        w.add(_band_tick(13, upper=110.0, lower=90.0)),  # changed back
    ]
    w.close()
    conn = sqlite3.connect(p)
    rows = conn.execute(
        "SELECT event_id,ts,segment,symbol,upper_circuit,lower_circuit,reason FROM price_bands ORDER BY id"
    ).fetchall()
    conn.close()
    assert rows == [
        (ids[2], 3.0, "CASH", "SBIN", 110.0, 90.0, "session_start"),
        (ids[8], 9.0, "CASH", "SBIN", 121.0, 99.0, "changed"),
        (ids[11], 12.0, "FUT", "SBIN", 125.0, 95.0, "session_start"),
        (ids[12], 13.0, "CASH", "SBIN", 110.0, 90.0, "changed"),
    ]
    assert w.bands_written == 4


def test_price_bands_restart_does_not_repeat_unchanged_band(tmp_path):
    p = tmp_path / "angel_full_2026-01-05.db"
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_band_tick(1, upper=110.0, lower=90.0))
    w.close(publish_open=False)
    w = FullDepthWriter(p, "ANGEL", flush_size=1)
    w.add(_band_tick(2, upper=110.0, lower=90.0))
    w.add(_band_tick(3, upper=115.5, lower=94.5))
    w.close()
    conn = sqlite3.connect(p)
    reasons = conn.execute("SELECT ts,reason FROM price_bands ORDER BY id").fetchall()
    conn.close()
    assert reasons == [(1.0, "session_start"), (3.0, "changed")]


def test_band_buffer_commits_with_its_tick(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1000, flush_sec=3600)
    eid = w.add(_band_tick(1, upper=110.0, lower=90.0, ltq=5))
    reader = sqlite3.connect(p)
    assert reader.execute("SELECT COUNT(*) FROM price_bands").fetchone()[0] == 0
    w.flush()
    assert reader.execute("SELECT event_id FROM price_bands").fetchall() == [(eid,)]
    assert reader.execute("SELECT last_traded_qty FROM ticks WHERE id=?", (eid,)).fetchone()[0] == 5
    reader.close()
    w.close()


def test_oversized_ltq_or_band_cannot_block_the_writer(tmp_path):
    p = tmp_path / "openalgo_full_2026-01-05.db"
    w = FullDepthWriter(p, "OPENALGO", flush_size=1)
    w.add(_band_tick(1, ltq=2**64, upper="1e307", lower=90.0))
    w.add(_band_tick(2, ltq=1e300, upper=float("inf"), lower=1.0))
    w.add(_band_tick(3, ltq=2**63 - 1, upper=110.0, lower=90.0))
    w.close()
    conn = sqlite3.connect(p)
    assert [r[0] for r in conn.execute("SELECT last_traded_qty FROM ticks ORDER BY id")] == [
        None,
        None,
        2**63 - 1,
    ]
    assert conn.execute("SELECT ts FROM price_bands").fetchall() == [(3.0,)]
    conn.close()


# --- Parquet And Finalize ---


def test_parquet_preserves_float_precision_and_nullable_chunks(tmp_path):
    db = tmp_path / "x.db"
    out = tmp_path / "x.parquet"
    c = sqlite3.connect(db)
    c.execute("create table x(id INTEGER PRIMARY KEY, ts REAL NOT NULL, price REAL, note TEXT)")
    c.executemany(
        "insert into x values(?,?,?,?)", [(1, 1.0004, 100.009, None), (2, 1.0005, 100.011, "now set")]
    )
    c.commit()
    meta = export_table(c, "x", out, row_group=1)
    c.close()
    t = pq.read_table(out).to_pydict()
    assert t["ts"] == [1.0004, 1.0005]
    assert t["price"] == [100.009, 100.011]
    assert t["note"] == [None, "now set"]
    assert meta["lossless_sqlite_values"] is True and meta["rows"] == 2


def test_parquet_round_trip_of_ltq_and_bands_is_exact(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=7)
    for n in range(1, 400):
        upper = 110.05 + (n // 100) * 5.35
        w.add(
            _band_tick(
                n + 0.123456789,
                symbol=f"S{n % 3}",
                upper=upper,
                lower=upper - 20.15,
                ltq=(None if n % 5 == 0 else n * 3),
            )
        )
    w.close()
    m = finalize(p, export_parquet=True)
    conn = sqlite3.connect(p)
    for kind, table in (("ticks", "ticks"), ("price_bands", "price_bands")):
        cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})")]
        expected = conn.execute(f"SELECT {','.join(cols)} FROM {table} ORDER BY 1").fetchall()
        got = pq.read_table(tmp_path / m["parquet"][kind]["file"]).to_pylist()
        assert [tuple(r[c] for c in cols) for r in got] == expected
    # 3 symbols x 4 band levels
    assert conn.execute("SELECT COUNT(*) FROM price_bands").fetchone()[0] == 3 * 4
    conn.close()
    schema = pq.read_schema(tmp_path / m["parquet"]["price_bands"]["file"])
    assert str(schema.field("upper_circuit").type) == "double" and not schema.field("reason").nullable
    ltq = pq.read_schema(tmp_path / m["parquet"]["ticks"]["file"]).field("last_traded_qty")
    assert str(ltq.type) == "int64" and ltq.nullable


def test_finalize_manifest_and_gzip(tmp_path):
    p = tmp_path / "kotak_full_2026-12-25.db"
    w = FullDepthWriter(p, "KOTAK")
    w.add(
        {
            "type": "TICK",
            "ts": 1,
            "segment": "INDEX",
            "symbol": "NIFTY 50",
            "ltp": 25000,
            "cum_vol": 0,
            "atp": 0,
            "best_bid": 0,
            "best_ask": 0,
            "oi": 0,
            "prev_close": 24900,
            "day_high": 25100,
            "day_low": 24800,
        }
    )
    with pytest.raises(BlockingIOError):
        finalize(p, compress=True)  # active recorder owns the cross-process lock
    w.close()
    reader = sqlite3.connect(p)
    # an open read transaction must not break publishing
    reader.execute("BEGIN")
    reader.execute("SELECT COUNT(*) FROM ticks").fetchone()
    m = finalize(p, compress=True, export_parquet=True)
    reader.close()
    assert m["integrity"] == "ok" and m["tick_count"] == 1
    assert len(m["sha256"]) == len(m["gzip_sha256"]) == 64
    assert set(m["parquet"]) == {"ticks", "depth", "summary_1m", "feed_events", "session_meta", "price_bands"}
    assert m["parquet"]["ticks"]["rows"] == 1
    assert m["parquet"]["summary_1m"]["rows"] == 1
    for meta in m["parquet"].values():
        assert (tmp_path / meta["file"]).exists() and len(meta["sha256"]) == 64
    gz = p.with_name(p.name + ".gz")
    assert digest(gz) == m["gzip_sha256"]
    restored = tmp_path / "restored.db"
    with gzip.open(gz, "rb") as src, restored.open("wb") as dst:
        dst.write(src.read())
    assert sqlite3.connect(restored).execute("select count(*) from ticks").fetchone()[0] == 1
    assert json.loads(p.with_suffix(".manifest.json").read_text())["finalized"] is True
    w2 = FullDepthWriter(p, "KOTAK")
    # reopening the session for writing withdraws the published manifest and gzip
    assert not p.with_suffix(".manifest.json").exists()
    w2.close()


def test_finalized_session_is_self_contained_rollback_journal_file(tmp_path):
    p = tmp_path / "kotak_full_2026-01-05.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_band_tick(1, upper=110.0, lower=90.0))
    w.close()
    m = finalize(p, export_parquet=True)
    header = p.read_bytes()[:20]
    assert (header[18], header[19]) == (1, 1)  # rollback journal, not WAL
    assert not (tmp_path / (p.name + "-wal")).exists() and not (tmp_path / (p.name + "-shm")).exists()
    assert sqlite3.connect(p).execute("pragma journal_mode").fetchone()[0] == "delete"
    assert digest(p) == m["sha256"]  # the mode switch happens before the checksum


def test_finalize_pending_continues_after_corrupt_database(tmp_path):
    corrupt = tmp_path / "kotak_full_2000-01-01.db"
    corrupt.write_text("not sqlite")
    good = tmp_path / "kotak_full_2000-01-02.db"
    writer = FullDepthWriter(good, "KOTAK")
    writer.add(event(61, 100))
    writer.close()
    with pytest.raises(RuntimeError, match="failed finalization"):
        finalize_pending(tmp_path, "kotak_full_")
    assert good.with_suffix(".manifest.json").exists()


def test_finalize_after_unclean_shutdown_publishes_open_minutes(tmp_path):
    p = tmp_path / "kotak_full_2026-12-24.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date="2026-12-24")
    w.add(_sym_event(61, "AAA", 1))
    w.add(_sym_event(70, "BBB", 1))
    w.flush()
    w.conn.close()
    w.lock.close()  # crash: no summary rows yet
    assert sqlite3.connect(p).execute("select count(*) from depth_summary_1m").fetchone()[0] == 0
    m = finalize(p, export_parquet=True)
    assert m["summary_count"] == 2
    c = sqlite3.connect(p)
    # finalize adds no session_meta row for another date
    assert c.execute("select count(*) from session_meta").fetchone()[0] == 1
    c.close()


def test_finalize_recovery_keeps_real_recording_end(tmp_path):
    p = tmp_path / "kotak_full_2026-12-22.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date="2026-12-22")
    w.add(_sym_event(61, "A", 1))
    w.add(_sym_event(70, "A", 2))
    w.flush()
    w.conn.close()
    w.lock.close()
    finalize(p, export_parquet=True)
    ended = sqlite3.connect(p).execute("select ended_ts from session_meta").fetchone()[0]
    assert ended == 70


# --- Archive And Retention ---


def test_archive_removes_only_verified_old_sqlite(tmp_path):
    db = tmp_path / "kotak_full_2000-01-03.db"
    writer = FullDepthWriter(db, "KOTAK")
    writer.add(event(61, 100))
    writer.close()
    manifest = finalize(db, export_parquet=True)
    archive_old(tmp_path, keep_days=5)
    assert not db.exists()
    assert db.with_suffix(".manifest.json").exists()
    for artifact in manifest["parquet"].values():
        assert (tmp_path / artifact["file"]).exists()


def test_archive_fails_closed_for_corrupt_or_symlinked_artifact(tmp_path):
    db = tmp_path / "angel_full_2000-01-03.db"
    writer = FullDepthWriter(db, "ANGEL")
    writer.add(event(61, 100))
    writer.close()
    manifest = finalize(db, export_parquet=True)
    artifact = tmp_path / manifest["parquet"]["ticks"]["file"]
    artifact.write_bytes(b"corrupt")
    archive_old(tmp_path, keep_days=5)
    assert db.exists()

    outside = tmp_path.parent / "outside-ticks.parquet"
    outside.write_bytes(b"corrupt")
    artifact.unlink()
    artifact.symlink_to(outside)
    archive_old(tmp_path, keep_days=5)
    assert db.exists()


def test_archive_skips_a_non_object_manifest_and_archives_the_other_sessions(tmp_path):
    good = tmp_path / "kotak_full_2000-01-04.db"
    writer = FullDepthWriter(good, "KOTAK")
    writer.add(event(61, 100))
    writer.close()
    finalize(good, export_parquet=True)
    bad = tmp_path / "kotak_full_2000-01-03.db"  # sorted first, so it is checked before `good`
    FullDepthWriter(bad, "KOTAK").close()
    manifest = json.loads(good.with_suffix(".manifest.json").read_text())
    entries = [
        "[]",
        "null",
        "123",
        json.dumps({**manifest, "file": bad.name, "parquet": "bad"}),
        json.dumps({**manifest, "file": bad.name, "parquet": {k: "bad" for k in manifest["parquet"]}}),
    ]
    for content in entries:
        bad.with_suffix(".manifest.json").write_text(content)
        assert _verified_archive(tmp_path, bad) is None, content
    archive_old(tmp_path, keep_days=5)
    assert bad.exists() and not good.exists()


def test_archive_refuses_a_size_that_is_not_a_byte_count(tmp_path):
    db = tmp_path / "kotak_full_2000-01-04.db"
    writer = FullDepthWriter(db, "KOTAK")
    writer.add(event(61, 100))
    writer.close()
    finalize(db, export_parquet=True)
    sidecar = db.with_suffix(".manifest.json")
    good = json.loads(sidecar.read_text())
    assert _verified_archive(tmp_path, db) is not None
    kind = next(iter(good["parquet"]))
    for changed in (
        {**good, "size_bytes": float(good["size_bytes"])},
        {**good, "parquet": {**good["parquet"], kind: {**good["parquet"][kind], "size_bytes": "12"}}},
    ):
        sidecar.write_text(json.dumps(changed))
        assert _verified_archive(tmp_path, db) is None


def test_archive_requires_the_price_bands_artifact(tmp_path):
    db = tmp_path / "kotak_full_2000-01-03.db"
    w = FullDepthWriter(db, "KOTAK", trade_date="2000-01-03", flush_size=1)
    w.add(_band_tick(61, upper=110.0, lower=90.0))
    w.close()
    m = finalize(db, export_parquet=True)
    mp = db.with_suffix(".manifest.json")
    broken = dict(m)
    broken["parquet"] = {k: v for k, v in m["parquet"].items() if k != "price_bands"}
    mp.write_text(json.dumps(broken))
    archive_old(tmp_path, keep_days=5)
    assert db.exists()  # a manifest without the price_bands Parquet copy is not enough
    mp.write_text(json.dumps(m))
    (tmp_path / m["parquet"]["price_bands"]["file"]).write_bytes(b"corrupt")
    archive_old(tmp_path, keep_days=5)
    assert db.exists()
    (tmp_path / m["parquet"]["price_bands"]["file"]).unlink()
    finalize(db, export_parquet=True)
    archive_old(tmp_path, keep_days=5)
    assert not db.exists()  # all six artifacts verify


def test_archive_table_probe_creates_no_sqlite_side_files(tmp_path):
    db = tmp_path / "kotak_full_2000-01-03.db"
    w = FullDepthWriter(db, "KOTAK", trade_date="2000-01-03", flush_size=1)
    w.add(_band_tick(61, upper=110.0, lower=90.0))
    w.close()
    finalize(db, export_parquet=True)
    for side in ("-wal", "-shm"):
        (tmp_path / (db.name + side)).unlink(missing_ok=True)
    assert _verified_archive(tmp_path, db) is not None
    assert not (tmp_path / (db.name + "-wal")).exists() and not (tmp_path / (db.name + "-shm")).exists()


def test_archived_session_returns_410_and_snapshots_are_pruned(tmp_path, monkeypatch):
    db = tmp_path / "kotak_full_2000-01-03.db"
    w = FullDepthWriter(db, "KOTAK", trade_date="2000-01-03")
    w.add(_sym_event(61, "A", 1))
    w.close()
    finalize(db, export_parquet=True)
    snaps = tmp_path / "snapshots"
    snaps.mkdir()
    old_snap = snaps / "kotak_full_2000-01-03.snapshot.db"
    old_snap.write_bytes(b"s")
    archive_old(tmp_path, keep_days=5)
    assert not db.exists() and not old_snap.exists()
    monkeypatch.setattr(data_server, "RECORDINGS_DIR", tmp_path)
    monkeypatch.setattr(data_server, "FILE_PREFIX", "kotak_full_")
    with pytest.raises(data_server.HTTPException) as exc:
        data_server.db_path("2000-01-03")
    assert exc.value.status_code == 410


# --- API ---


def test_api_auth_paging_and_snapshot(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=10)
    for n in range(3):
        d = make_depth(
            receive_ts=1000 + n,
            exchange_ts=None,
            segment="CASH",
            symbol="SBIN",
            token="3045",
            sequence_number=n,
            bids=[{"price": 100, "quantity": 10, "orders": 1}],
            asks=[{"price": 100.05, "quantity": 20, "orders": 2}],
        )
        w.add(
            {
                "type": "TICK",
                "ts": 1000 + n,
                "segment": "CASH",
                "symbol": "SBIN",
                "ltp": 100 + n,
                "cum_vol": n,
                "atp": 100,
                "best_bid": 100,
                "best_ask": 100.05,
                "oi": 0,
                "prev_close": 99,
                "day_high": 102,
                "day_low": 98,
                "_depth": d,
            }
        )
    d = make_depth(
        receive_ts=1001,
        exchange_ts=1001,
        segment="FUT",
        symbol="SBIN",
        token="F1",
        sequence_number=99,
        bids=[{"price": 101, "quantity": 5, "orders": 1}],
        asks=[{"price": 101.05, "quantity": 8, "orders": 1}],
    )
    w.add(
        {
            "type": "TICK",
            "ts": 1001,
            "segment": "FUT",
            "symbol": "SBIN",
            "ltp": 101,
            "cum_vol": 1,
            "atp": 101,
            "best_bid": 101,
            "best_ask": 101.05,
            "oi": 1000,
            "prev_close": 100,
            "day_high": 102,
            "day_low": 100,
            "_depth": d,
        }
    )
    w.add({"type": "DISCONNECT", "ts": 1002.5, "gap_sec": 3.5, "message": "test gap"})
    w.close()
    token = "x" * 64
    eod_db = tmp_path / "eod.db"
    read_at = dt.datetime(2026, 12, 24, 21, 0, tzinfo=IST).timestamp()  # corporate actions read that evening
    _make_eod_db(eod_db, ["2026-12-24"], ca_months=[("2026-12", read_at)])
    monkeypatch.setenv("DATA_SOURCE", "kotak")
    monkeypatch.setenv("RECORDINGS_DIR", str(tmp_path))
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path / "snapshots"))
    monkeypatch.setenv("FILE_PREFIX", "kotak_full_")
    monkeypatch.setenv("DATA_API_TOKEN", token)
    monkeypatch.setenv("EOD_DB_PATH", str(eod_db))
    monkeypatch.setenv("EOD_MIN_EQ_ROWS", "1")
    monkeypatch.setenv("EOD_MIN_FO_STOCKS", "1")
    import data_server as api

    importlib.reload(api)
    # The EOD file of 2026-12-24 is checked on that evening, after its 20:00 deadline.
    monkeypatch.setattr(api, "ist_now", lambda: dt.datetime(2026, 12, 24, 21, 0, tzinfo=IST))
    c = TestClient(api.app)
    assert c.get("/v1/health").status_code == 401
    h = {"Authorization": f"Bearer {token}"}
    assert c.get("/v1/help").status_code == 401
    help_payload = c.get("/v1/help", headers=h).json()
    assert help_payload["version"] == "1.0.0" and help_payload["source"] == "kotak"
    assert help_payload["cursors"]["depth_summary"] == ["after_minute_ts", "after_segment", "after_symbol"]
    schema = c.get("/openapi.json").json()
    assert "BearerAuth" in schema["components"]["securitySchemes"]
    assert schema["paths"]["/v1/depth"]["get"]["tags"] == ["Market data"]
    assert c.get("/v1/health", headers=h).json()["tick_count"] == 4
    eod_status = c.get("/v1/eod/health", headers=h).json()
    assert eod_status["cash"]["rows"] == 1 and eod_status["status"] == "ok"
    assert eod_status["cash"]["verified_sessions"] == 1 and eod_status["fo"]["verified_sessions"] == 1
    assert eod_status["ready_for"] == "2026-12-24" and eod_status["ready"]
    er = c.get("/v1/eod?start=2026-12-01&limit=1", headers=h).json()
    assert er["count"] == 1 and er["rows"][0]["symbol"] == "SBIN" and er["rows"][0]["avg_price"] == 1.2
    assert c.get("/v1/eod?start=not-a-date", headers=h).status_code == 400
    assert c.get("/v1/eod?start=2026-12-31&end=2026-01-01", headers=h).status_code == 400
    # not finalized: no manifest is published
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 409
    p.with_suffix(".manifest.json").write_text('{"finalized": true, "trade_date": "' + day + '"}')
    # a manifest file alone cannot override finalized=0 in the DB
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 409
    p.with_suffix(".manifest.json").unlink()
    x = c.get(f"/v1/ticks?date={day}&limit=2", headers=h).json()
    assert x["count"] == 2 and x["next_after"] == 2
    y = c.get(f"/v1/depth?date={day}&after_event_id=2", headers=h).json()
    assert y["count"] == 2 and y["rows"][0]["sequence_number"] == 2
    gaps = c.get(f"/v1/feed-events?date={day}&after_id=0&limit=10", headers=h).json()
    assert gaps["count"] == 1 and gaps["rows"][0]["event_type"] == "DISCONNECT"
    assert gaps["next_after"] == gaps["rows"][0]["id"]
    sm = c.get(f"/v1/depth-summary?date={day}&limit=1", headers=h).json()
    assert sm["count"] == 1 and "segment" in sm["next_after"]
    cur = sm["next_after"]
    sm2 = c.get(
        f"/v1/depth-summary?date={day}&after_minute_ts={cur['minute_ts']}&after_segment={cur['segment']}&after_symbol={cur['symbol']}&limit=1",
        headers=h,
    ).json()
    assert sm2["count"] == 1 and sm2["rows"][0]["segment"] != sm["rows"][0]["segment"]
    current_writer = FullDepthWriter(p, "KOTAK", flush_size=1)
    current_writer.add(
        {
            "type": "TICK",
            "ts": time.time(),
            "segment": "CASH",
            "symbol": "CURRENT",
            "ltp": 1,
            "cum_vol": 1,
            "atp": 1,
            "best_bid": 0.9,
            "best_ask": 1.1,
            "oi": 0,
            "prev_close": 1,
            "day_high": 1,
            "day_low": 1,
        }
    )
    current_writer.flush()
    active = c.get(f"/v1/depth-summary?date={day}&symbol=CURRENT", headers=h).json()
    assert active["count"] == 0  # open minute stays above the watermark while recording
    current_writer.close()
    closed = c.get(f"/v1/depth-summary?date={day}&symbol=CURRENT", headers=h).json()
    assert closed["count"] == 1  # graceful close publishes the final minute
    z = c.post(f"/v1/sessions/{day}/snapshot", headers=h)
    assert z.status_code == 200 and len(z.json()["sha256"]) == 64
    assert c.get(f"/v1/sessions/{day}/snapshot", headers=h).status_code == 200
    finalize(p, export_parquet=True)
    assert c.get(f"/v1/sessions/{day}/file", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/ticks", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/depth", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/summary_1m", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/feed_events", headers=h).status_code == 200
    assert c.get(f"/v1/sessions/{day}/parquet/session_meta", headers=h).status_code == 200
    manifest = json.loads(p.with_suffix(".manifest.json").read_text())
    ticks_file = tmp_path / manifest["parquet"]["ticks"]["file"]
    ticks_file.write_bytes(b"corrupt")
    assert c.get(f"/v1/sessions/{day}/parquet/ticks", headers=h).status_code == 409
    depth_file = tmp_path / manifest["parquet"]["depth"]["file"]
    outside = tmp_path.parent / "outside.parquet"
    outside.write_bytes(depth_file.read_bytes())
    depth_file.unlink()
    depth_file.symlink_to(outside)
    assert c.get(f"/v1/sessions/{day}/parquet/depth", headers=h).status_code == 409


def test_api_serves_price_bands_and_ltq(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1)
    w.add(_band_tick(1000, upper=110.0, lower=90.0, ltq=11))
    w.add(_band_tick(1001, symbol="INFY", upper=1600.0, lower=1300.0))
    w.add(_band_tick(1002, upper=121.0, lower=99.0, ltq=None))
    w.close()
    token = "y" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "snapshots"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
        "EOD_DB_PATH": str(tmp_path / "eod.db"),
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app)
    h = {"Authorization": f"Bearer {token}"}
    assert c.get(f"/v1/price-bands?date={day}").status_code == 401
    help_payload = c.get("/v1/help", headers=h).json()
    assert ("GET", "/v1/price-bands") in {(e["method"], e["path"]) for e in help_payload["endpoints"]}
    assert (
        help_payload["cursors"]["price_bands"] == ["after_id"]
        and "price_bands" in help_payload["parquet_kinds"]
    )
    assert "/v1/price-bands" in c.get("/openapi.json").json()["paths"]
    first = c.get(f"/v1/price-bands?date={day}&limit=2", headers=h).json()
    assert [(r["symbol"], r["reason"]) for r in first["rows"]] == [
        ("SBIN", "session_start"),
        ("INFY", "session_start"),
    ]
    rest = c.get(f"/v1/price-bands?date={day}&after_id={first['next_after']}", headers=h).json()
    assert (
        rest["count"] == 1
        and rest["rows"][0]["upper_circuit"] == 121.0
        and rest["rows"][0]["reason"] == "changed"
    )
    sbin = c.get(f"/v1/price-bands?date={day}&symbol=sbin", headers=h).json()
    assert [r["lower_circuit"] for r in sbin["rows"]] == [90.0, 99.0]
    assert c.get(f"/v1/price-bands?date={day}&limit=0", headers=h).status_code == 422
    assert c.get("/v1/price-bands?date=bad", headers=h).status_code == 400
    ticks = c.get(f"/v1/ticks?date={day}", headers=h).json()["rows"]
    assert [r["last_traded_qty"] for r in ticks] == [11, None, None]
    finalize(p, export_parquet=True)
    r = c.get(f"/v1/sessions/{day}/parquet/price_bands", headers=h)
    assert r.status_code == 200
    got = pq.read_table(__import__("io").BytesIO(r.content)).to_pylist()
    assert [x["upper_circuit"] for x in got] == [110.0, 1600.0, 121.0]
    assert c.get(f"/v1/sessions/{day}/parquet/raw", headers=h).status_code == 400


def test_api_tolerates_corrupt_session_empty_eod_db_and_holidays(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    good = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(good, "KOTAK", flush_size=1)
    w.add(_band_tick(1000))
    w.add(_band_tick(1001, segment="INDEX", symbol="NIFTY 50"))
    w.close(publish_open=False)
    (tmp_path / "kotak_full_2026-01-02.db").write_bytes(b"not a database" * 100)
    eod = tmp_path / "eod.db"
    sqlite3.connect(eod).close()  # exists, but has no tables yet
    holidays = tmp_path / "data"
    holidays.mkdir()
    (holidays / "nse_holidays.txt").write_text(f"{day}  # test holiday\n")
    token = "z" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "s"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
        "EOD_DB_PATH": str(eod),
        "HOLIDAY_DIR": str(holidays),
        "FULL_DEPTH_MARKET_OPEN": "00:00",
        "FULL_DEPTH_MARKET_CLOSE": "23:59",
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app)
    h = {"Authorization": f"Bearer {token}"}
    listed = c.get("/v1/sessions", headers=h)
    assert listed.status_code == 200
    broken = [s for s in listed.json()["sessions"] if s["trade_date"] == "2026-01-02"][0]
    assert broken["error"].startswith("unreadable")
    assert c.get("/v1/eod/health", headers=h).json()["status"] == "empty"
    health = c.get("/v1/health", headers=h).json()
    assert health["holiday"] is True and health["status"] == "closed"
    assert health["depth_coverage_pct"] == 0  # live value: one CASH tick, no depth yet


def test_api_corrupt_or_empty_session_db_is_409_and_cursors_are_bounded(tmp_path, monkeypatch):
    zero, corrupt = "2026-01-05", "2026-01-06"
    (tmp_path / f"kotak_full_{zero}.db").write_bytes(b"")  # 0-byte file
    (tmp_path / f"kotak_full_{corrupt}.db").write_bytes(b"not a database" * 100)  # newest session
    (tmp_path / "kotak_full_2026-01-02.manifest.json").write_text("{broken")
    (tmp_path / "kotak_full_2026-01-01.manifest.json").write_text(json.dumps({"trade_date": None}))
    token = "z" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "s"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
        "EOD_DB_PATH": str(tmp_path / "eod.db"),
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app, raise_server_exceptions=False)
    h = {"Authorization": f"Bearer {token}"}
    assert c.get("/v1/health", headers=h).status_code == 409
    for day in (zero, corrupt):
        for path in (
            f"/v1/sessions/{day}/manifest",
            f"/v1/ticks?date={day}",
            f"/v1/feed-events?date={day}",
            f"/v1/depth-summary?date={day}",
        ):
            assert c.get(path, headers=h).status_code == 409, path
    assert c.post(f"/v1/sessions/{corrupt}/snapshot", headers=h).status_code == 409
    listed = c.get("/v1/sessions", headers=h)
    assert listed.status_code == 200
    listing = listed.json()["sessions"]
    assert len(listing) == 4  # a null trade_date sorts by its file name's date; nothing is dropped
    by_day = {x["trade_date"]: x for x in listing}
    assert by_day["2026-01-02"]["error"] == "unreadable: ManifestError"
    assert listing[-1]["trade_date"] is None  # sorted by its file name's date, 2026-01-01
    for name in ("after_id", "after_minute_ts"):
        path = "/v1/feed-events" if name == "after_id" else "/v1/depth-summary"
        assert c.get(f"{path}?date={zero}&{name}={2**63}", headers=h).status_code == 422


def test_verified_download_requires_a_size(tmp_path):
    artifact = tmp_path / "a.bin"
    artifact.write_bytes(b"x")
    with pytest.raises(HTTPException) as err:
        data_server.verified_download(artifact, sha256(artifact), None, directory=tmp_path)
    assert err.value.status_code == 409


def test_writer_summary_accepts_numeric_strings_like_the_stored_row(tmp_path):
    w = FullDepthWriter(tmp_path / "s.db", "KOTAK", flush_size=1)
    e = _sym_event(61, "AAA", 1)
    w.add(dict(e, cum_vol="1200.0", oi="5", ltp=str(e["ltp"])))
    w.add(_sym_event(125, "AAA", 2))
    w.close()
    c = sqlite3.connect(tmp_path / "s.db")
    assert c.execute("select volume_start from depth_summary_1m where minute_ts=60").fetchone()[0] == 1200
    c.close()


def _calendar_api(tmp_path, monkeypatch, now):
    rec = tmp_path / "rec"
    rec.mkdir()
    for name in (
        "kotak_full_2026-12-22.db",
        "kotak_full_2026-12-22.manifest.json",  # finalized
        "kotak_full_2026-12-21.manifest.json",  # archived: SQLite removed
        "kotak_full_2026-12-23.db",  # recorded, never published
        "kotak_full_2026-12-28.db",  # today, recorder running
    ):
        (rec / name).write_text("{}")
    data = tmp_path / "data"
    data.mkdir()
    (data / "nse_holidays.txt").write_text("2026-12-25  # Christmas\n")
    (data / "nse_special_sessions.txt").write_text("2026-12-27  # Test session\n")
    eod = tmp_path / "eod.db"
    read_at = dt.datetime(2026, 12, 28, 9, 0, tzinfo=IST).timestamp()
    _make_eod_db(eod, ["2026-12-21", "2026-12-22", "2026-12-23"], ca_months=[("2026-12", read_at)])
    token = "c" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(rec),
        "SNAPSHOT_DIR": str(tmp_path / "snap"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
        "EOD_DB_PATH": str(eod),
        "EOD_MIN_EQ_ROWS": "1",
        "EOD_MIN_FO_STOCKS": "1",
        "HOLIDAY_DIR": str(data),
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    monkeypatch.setattr(api, "ist_now", lambda: now)
    return api, TestClient(api.app), {"Authorization": f"Bearer {token}"}


def test_api_calendar_tells_holidays_weekends_special_and_missing_sessions(tmp_path, monkeypatch):
    now = dt.datetime(2026, 12, 28, 10, 0, tzinfo=IST)
    api, c, h = _calendar_api(tmp_path, monkeypatch, now)
    r = c.get("/v1/calendar?start=2026-12-21&end=2026-12-29", headers=h).json()
    days = {d["date"]: d for d in r["days"]}
    assert {k: v["session"] for k, v in days.items()} == {
        "2026-12-21": "archived",
        "2026-12-22": "finalized",
        "2026-12-23": "unpublished",
        "2026-12-24": "missing",
        "2026-12-25": None,
        "2026-12-26": None,
        "2026-12-27": "missing",  # a special session without a recording
        "2026-12-28": "live",
        "2026-12-29": "pending",
    }
    assert (days["2026-12-25"]["reason"], days["2026-12-25"]["description"]) == ("holiday", "Christmas")
    assert days["2026-12-26"]["reason"] == "weekend" and days["2026-12-26"]["open_time"] is None
    assert days["2026-12-27"]["trading_day"] and days["2026-12-27"]["reason"] == "special_session"
    assert (days["2026-12-24"]["open_time"], days["2026-12-24"]["close_time"]) == ("09:15", "15:30")
    assert r["missing_sessions"] == ["2026-12-24", "2026-12-27"] and r["holiday_list_years"] == [2026]
    assert len(c.get("/v1/calendar", headers=h).json()["days"]) == 61  # 30 days back and ahead
    for bad in (
        "start=2026-12-30&end=2026-12-01",
        "start=20261201",
        "start=2026-02-30",
        "start=2020-01-01&end=2026-01-01",
    ):
        assert c.get(f"/v1/calendar?{bad}", headers=h).status_code == 400, bad
    assert "/v1/calendar" in {e["path"] for e in c.get("/v1/help", headers=h).json()["endpoints"]}


def test_api_eod_fo_and_corporate_actions_for_a_scanner(tmp_path, monkeypatch):
    now = dt.datetime(2026, 12, 28, 10, 0, tzinfo=IST)
    api, c, h = _calendar_api(tmp_path, monkeypatch, now)
    conn = sqlite3.connect(tmp_path / "eod.db")
    conn.execute(
        "INSERT INTO eod_bhavcopy VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", _cash_row("2026-12-23", "ZZZ", "BE")
    )
    conn.execute("UPDATE eod_sessions SET row_count=2 WHERE trade_date='2026-12-23'")
    conn.execute(
        "INSERT INTO eod_bhavcopy VALUES('2026-12-01','TECHM','EQ',2000,1000,1010,990,1000,1000,1000,10,1,1,5,50)"
    )
    conn.execute("INSERT INTO eod_sessions VALUES('2026-12-01',1,1,1,1)")
    actions = [
        ("2026-12-01", "TECHM", "Bonus 1:1", "EQ", "bonus", 1, 1, None, None, None, None, None, None),
        (
            "2026-12-01",
            "TECHM",
            "Dividend - Rs 20 Per Share",
            "EQ",
            "dividend",
            None,
            None,
            None,
            None,
            20.0,
            None,
            None,
            None,
        ),
        (
            "2026-12-02",
            "INTERARCH",
            "Face Value Split (Sub-Division) - From Rs 10/- Per Share To Rs 2/- Per Share",
            "EQ",
            "split",
            None,
            None,
            10.0,
            2.0,
            None,
            None,
            None,
            None,
        ),
    ]
    conn.executemany("INSERT INTO corp_actions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", actions)
    conn.commit()
    conn.close()
    rows = c.get("/v1/eod?start=2026-12-23&end=2026-12-23", headers=h).json()["rows"]
    assert [(r["symbol"], r["series"]) for r in rows] == [("SBIN", "EQ"), ("ZZZ", "BE")]
    assert set(rows[0]) == {
        "trade_date",
        "symbol",
        "series",
        "prev_close",
        "open",
        "high",
        "low",
        "last_price",
        "close",
        "avg_price",
        "tot_vol",
        "turnover_lacs",
        "no_of_trades",
        "deliv_qty",
        "deliv_pct",
    }
    assert [r["symbol"] for r in c.get("/v1/eod?start=2026-12-23&series=BE", headers=h).json()["rows"]] == [
        "ZZZ"
    ]
    page = c.get("/v1/eod?start=2026-12-22&limit=1", headers=h).json()
    nxt = page["next_after"]
    second = c.get(
        f"/v1/eod?start=2026-12-22&limit=5&after_date={nxt['trade_date']}&after_symbol={nxt['symbol']}"
        f"&after_series={nxt['series']}",
        headers=h,
    ).json()["rows"]
    assert [(r["trade_date"], r["symbol"]) for r in second] == [("2026-12-23", "SBIN"), ("2026-12-23", "ZZZ")]
    assert c.get("/v1/eod?series=SM", headers=h).status_code == 400
    fo = c.get("/v1/fo/futures?date=2026-12-22", headers=h).json()["rows"]
    assert [(r["symbol"], r["inst_type"]) for r in fo] == [("NIFTY", "IDF"), ("TCS", "STF")]
    assert [
        r["symbol"] for r in c.get("/v1/fo/futures?date=2026-12-22&inst_type=STF", headers=h).json()["rows"]
    ] == ["TCS"]
    ca = c.get("/v1/corp-actions?start=2026-12-01&end=2026-12-31", headers=h).json()["rows"]
    factors = {(r["symbol"], r["kind"]): r["adj_factor"] for r in ca}
    assert factors == {("TECHM", "bonus"): 0.5, ("TECHM", "dividend"): 0.99, ("INTERARCH", "split"): 0.2}
    assert c.get("/v1/corp-actions?start=2026-11-01", headers=h).status_code == 409  # November never read
    conn = sqlite3.connect(tmp_path / "eod.db")
    conn.execute("UPDATE fo_sessions SET complete=0 WHERE trade_date='2026-12-22'")
    conn.commit()
    conn.close()
    assert c.get("/v1/fo/futures?date=2026-12-21", headers=h).status_code == 409  # fail closed
    health = c.get("/v1/eod/health", headers=h).json()
    assert health["fo"]["incomplete_sessions"] == 1 and health["status"] == "incomplete"


def test_api_eod_ready_needs_cash_fo_and_corporate_actions_after_the_close(tmp_path, monkeypatch):
    api, c, h = _calendar_api(tmp_path, monkeypatch, dt.datetime(2026, 12, 23, 21, 0, tzinfo=IST))
    health = c.get("/v1/eod/health", headers=h).json()
    # The corporate actions were read on 28 Dec, after the 23rd: everything for the 23rd is in.
    assert (health["latest_trading_day"], health["ready_for"], health["ready"]) == (
        "2026-12-23",
        "2026-12-23",
        True,
    )
    conn = sqlite3.connect(tmp_path / "eod.db")
    conn.execute(
        "UPDATE corp_action_months SET synced_ts=?",
        (dt.datetime(2026, 12, 22, 21, 0, tzinfo=IST).timestamp(),),
    )
    conn.commit()
    conn.close()
    health = c.get("/v1/eod/health", headers=h).json()
    assert health["ready_for"] == "2026-12-22" and not health["ready"]  # actions not read after the 23rd
    conn = sqlite3.connect(tmp_path / "eod.db")
    conn.execute("DELETE FROM fo_futures WHERE trade_date='2026-12-22'")
    conn.execute("DELETE FROM fo_sessions WHERE trade_date='2026-12-22'")
    conn.commit()
    conn.close()
    health = c.get("/v1/eod/health", headers=h).json()
    assert health["fo"]["missing_trading_days"] == ["2026-12-22"]
    assert health["ready_for"] == "2026-12-21" and health["status"] == "incomplete"


def test_api_help_lists_the_real_routes_and_api_md_documents_each_one(tmp_path, monkeypatch):
    import re as _re

    now = dt.datetime(2026, 12, 28, 10, 0, tzinfo=IST)
    api, c, h = _calendar_api(tmp_path, monkeypatch, now)
    payload = c.get("/v1/help", headers=h).json()
    routes = {
        f"{m} {r.path}"
        for r in api.app.routes
        if getattr(r, "path", "").startswith("/v1/")
        for m in getattr(r, "methods", ())
    }
    listed = [f"{e['method']} {e['path']}" for e in payload["endpoints"]]
    assert set(listed) == routes and len(listed) == len(routes)
    ticks = next(e for e in payload["endpoints"] if e["path"] == "/v1/ticks")
    assert ticks["query"][0] == {"name": "date", "required": True, "default": None}
    assert {"name": "limit", "required": False, "default": 10000} in ticks["query"]
    assert payload["limits"]["max_rows_per_page"] == api.MAX_LIMIT
    assert set(payload["session_states"]) == {
        "finalized",
        "archived",
        "live",
        "unpublished",
        "pending",
        "missing",
    }
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "API.md"), encoding="utf-8") as handle:
        doc = handle.read()
    table = set(_re.findall(r"^\| (GET|POST) \| `(/v1/[^`]+)` \|", doc, _re.M))
    assert {f"{m} {p}" for m, p in table} == routes  # every route in the endpoint table, nothing extra
    today = tmp_path / "rec" / "kotak_full_2026-12-28.db"
    today.unlink()
    FullDepthWriter(today, "KOTAK", trade_date="2026-12-28").close(publish_open=False)  # real, readable
    health = c.get("/v1/health", headers=h).json()
    assert health["today_session"] == "live" and health["trade_date"] == "2026-12-28"
    today.unlink()  # today's recording vanished: an older file stays the latest
    (tmp_path / "rec" / "kotak_full_2026-12-23.db").unlink()
    FullDepthWriter(tmp_path / "rec" / "kotak_full_2026-12-23.db", "KOTAK", trade_date="2026-12-23").close(
        publish_open=False
    )
    assert c.get("/v1/health", headers=h).json()["today_session"] == "missing"


def test_api_404_says_why_a_session_is_absent(tmp_path, monkeypatch):
    now = dt.datetime(2026, 12, 28, 10, 0, tzinfo=IST)
    api, c, h = _calendar_api(tmp_path, monkeypatch, now)

    def detail(path):
        r = c.get(path, headers=h)
        assert r.status_code == 404, path
        return r.json()["detail"]

    assert "not an NSE trading day: holiday (Christmas)" in detail("/v1/ticks?date=2026-12-25")
    assert "not an NSE trading day: weekend" in detail("/v1/sessions/2026-12-26/manifest")
    assert detail("/v1/feed-events?date=2026-12-24").startswith("session missing")
    assert detail("/v1/sessions/2026-12-27/file").startswith("session missing")  # special session
    assert "has not opened yet" in detail("/v1/depth?date=2026-12-29")
    assert detail("/v1/sessions/2026-12-24/parquet/ticks").startswith("session missing")
    assert detail("/v1/sessions/2026-12-23/parquet/ticks") == "finalized manifest not found"
    assert "archived" in detail("/v1/sessions/2026-12-21/file")


def test_api_eod_health_lists_missing_trading_days(tmp_path, monkeypatch):
    api, c, h = _calendar_api(tmp_path, monkeypatch, dt.datetime(2026, 12, 28, 10, 0, tzinfo=IST))
    health = c.get("/v1/eod/health", headers=h).json()
    assert health["cash"]["missing_trading_days"] == [
        "2026-12-24",
        "2026-12-27",
    ]  # not the holiday or Saturday
    assert health["status"] == "incomplete"  # a missing trading day makes the EOD data incomplete
    assert health["ready_for"] == "2026-12-23" and not health["ready"]  # latest trading day is 28 Dec
    monkeypatch.setattr(api, "ist_now", lambda: dt.datetime(2026, 12, 28, 20, 30, tzinfo=IST))
    assert c.get("/v1/eod/health", headers=h).json()["cash"]["missing_trading_days"][-1] == "2026-12-28"


def test_read_only_sqlite_opens_paths_with_uri_characters(tmp_path):
    import telegram_notify as tn

    folder = tmp_path / "a#1%20b?c"
    folder.mkdir()
    db = folder / "x#y.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE t(a)")
    conn.execute("INSERT INTO t VALUES (1)")
    conn.commit()
    conn.close()
    for open_ro in (lambda p: data_server.connect(p, readonly=True), tn.open_ro):
        ro = open_ro(db)
        try:
            assert ro.execute("SELECT COUNT(*) FROM t").fetchone()[0] == 1
            with pytest.raises(sqlite3.OperationalError):
                ro.execute("INSERT INTO t VALUES (2)")
        finally:
            ro.close()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["a#1%20b?c"]  # no stray file from a cut URI


def test_api_corrupt_manifest_zero_tick_health_token_bands_and_empty_eod(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    db = tmp_path / f"kotak_full_{day}.db"
    FullDepthWriter(db, "KOTAK", flush_size=1).close(publish_open=False)  # a session without ticks
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    eod_loader.connect().close()  # schema only, no rows
    holidays = tmp_path / "data"
    holidays.mkdir()
    token = "z" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "s"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
        "EOD_DB_PATH": str(tmp_path / "eod.db"),
        "HOLIDAY_DIR": str(holidays),
        "FULL_DEPTH_MARKET_OPEN": "00:00",
        "FULL_DEPTH_MARKET_CLOSE": "23:59",
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app)
    h = {"Authorization": f"Bearer {token}"}
    health = c.get("/v1/health", headers=h).json()
    assert health["last_ts"] is None and health["last_tick_age_sec"] is None
    assert health["status"] == ("stale" if dt.datetime.now(IST).weekday() < 5 else "closed")
    assert c.get("/v1/eod/health", headers=h).json()["status"] == "empty"
    odd = c.get("/v1/health", headers={"Authorization": ("Bearer " + "\xe9" * 40).encode("latin-1")})
    assert odd.status_code == 401
    db.with_suffix(".manifest.json").write_text("{not json")
    for path in ("/v1/health", f"/v1/sessions/{day}/manifest", f"/v1/sessions/{day}/file",
                 f"/v1/sessions/{day}/parquet/ticks"):
        r = c.get(path, headers=h)
        assert r.status_code == 409 and "corrupt" in r.json()["detail"], path
    listed = c.get("/v1/sessions", headers=h)
    assert listed.status_code == 200 and listed.json()["sessions"][0]["error"].startswith("unreadable")
    db.with_suffix(".manifest.json").write_text("[]")  # valid JSON, but not a manifest object
    assert c.get(f"/v1/sessions/{day}/manifest", headers=h).status_code == 409
    assert api.band_paise(0.004) is None and api.band_paise(0.01) == 1
    assert api.same_text("\xe9", "\xe9") and not api.same_text("\xe9", "e")


def test_unverified_eod_rows_are_not_served(tmp_path):
    db = tmp_path / "unverified-eod.db"
    conn = sqlite3.connect(db)
    conn.executescript(eod_loader.SCHEMA)
    conn.execute(
        "INSERT INTO eod_bhavcopy VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", _cash_row("2026-01-01", "X")
    )
    conn.commit()
    with pytest.raises(HTTPException) as exc:
        require_verified(conn, "cash")  # rows without a session record
    conn.close()
    assert exc.value.status_code == 409


def test_download_slot_released_when_stream_never_starts(tmp_path, monkeypatch):
    monkeypatch.setattr(data_server, "_RECORDINGS_FD", os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY))
    monkeypatch.setattr(data_server, "SNAPSHOT_DIR", tmp_path / "snapshots")
    monkeypatch.setattr(data_server, "DOWNLOAD_SLOTS", __import__("threading").BoundedSemaphore(1))
    f = tmp_path / "a.bin"
    f.write_bytes(b"x" * 1000)
    sha = hashlib.sha256(f.read_bytes()).hexdigest()
    for _ in range(3):
        response = data_server.verified_download(f, sha, 1000)
        del response
        gc.collect()  # client vanished before the body was iterated
    response = data_server.verified_download(f, sha, 1000)
    assert response.headers["content-length"] == "1000"
    del response
    gc.collect()
    os.close(data_server._RECORDINGS_FD)


def test_binary_artifacts_are_not_gzip_reencoded(tmp_path, monkeypatch):
    monkeypatch.setattr(data_server, "API_TOKEN", "t" * 64)
    snaps = tmp_path / "snapshots"
    snaps.mkdir()
    snap = snaps / f"{data_server.FILE_PREFIX}2026-12-24.snapshot.db"
    snap.write_bytes(b"a" * 5000)
    record = {"file": snap.name, "size_bytes": 5000, "sha256": hashlib.sha256(b"a" * 5000).hexdigest()}
    data_server.snapshot_record(snap).write_text(json.dumps(record))
    monkeypatch.setattr(data_server, "SNAPSHOT_DIR", snaps)
    r = TestClient(data_server.app).get(
        "/v1/sessions/2026-12-24/snapshot",
        headers={"Authorization": "Bearer " + "t" * 64, "Accept-Encoding": "gzip"},
    )
    assert r.status_code == 200 and "content-encoding" not in r.headers
    assert r.headers["content-length"] == "5000"


# --- Snapshots ---


def test_snapshot_download_is_verified_against_its_record(tmp_path, monkeypatch):
    day = dt.datetime.now(IST).date().isoformat()
    w = FullDepthWriter(tmp_path / f"kotak_full_{day}.db", "KOTAK", flush_size=1)
    w.add(_band_tick(1000))
    w.close()
    token = "s" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(tmp_path / "snaps"),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app)
    h = {"Authorization": f"Bearer {token}"}
    assert c.get(f"/v1/sessions/{day}/snapshot", headers=h).status_code == 404
    made = c.post(f"/v1/sessions/{day}/snapshot", headers=h).json()
    snap = tmp_path / "snaps" / made["file"]
    assert snap.read_bytes()[18:20] == b"\x01\x01"  # rollback journal: opens without -wal/-shm
    got = c.get(f"/v1/sessions/{day}/snapshot", headers=h)
    assert got.status_code == 200 and hashlib.sha256(got.content).hexdigest() == made["sha256"]
    with api.SNAPSHOT_LOCK:  # a POST is replacing the file and its record
        busy = c.get(f"/v1/sessions/{day}/snapshot", headers=h)
    assert busy.status_code == 503 and busy.headers["retry-after"] == "5"
    snap.write_bytes(snap.read_bytes()[:-1] + b"\x00")
    assert c.get(f"/v1/sessions/{day}/snapshot", headers=h).status_code == 409


def test_snapshot_hash_runs_outside_the_snapshot_lock(tmp_path, monkeypatch):
    snaps = tmp_path / "snaps"
    snaps.mkdir()
    snap = snaps / f"{data_server.FILE_PREFIX}2026-12-24.snapshot.db"
    snap.write_bytes(b"b" * 100)
    data_server.snapshot_record(snap).write_text(
        json.dumps({"size_bytes": 100, "sha256": hashlib.sha256(b"b" * 100).hexdigest()})
    )
    monkeypatch.setattr(data_server, "SNAPSHOT_DIR", snaps)
    real = data_server.verified_download
    seen = []

    def spy(*args, **kwargs):
        seen.append(data_server.SNAPSHOT_LOCK.locked())
        return real(*args, **kwargs)

    monkeypatch.setattr(data_server, "verified_download", spy)
    response = data_server.get_snapshot("2026-12-24")
    assert seen == [False] and response.headers["content-length"] == "100"


def test_verified_download_closes_a_handed_in_descriptor_when_it_rejects(tmp_path):
    f = tmp_path / "a.bin"
    f.write_bytes(b"x")
    fd = os.open(f, os.O_RDONLY)
    with pytest.raises(data_server.HTTPException) as exc:
        data_server.verified_download(f, None, 1, fd=fd)
    assert exc.value.status_code == 409
    with pytest.raises(OSError):
        os.fstat(fd)  # already closed


def test_verified_download_rejects_a_size_that_is_not_a_byte_count(tmp_path):
    artifact = tmp_path / "a.bin"
    artifact.write_bytes(b"x")
    for size in ("not-an-int", True, -1, 1.0):
        fd = os.open(artifact, os.O_RDONLY)
        with pytest.raises(HTTPException) as exc:
            data_server.verified_download(artifact, sha256(artifact), size, directory=tmp_path, fd=fd)
        assert exc.value.status_code == 409, size
        with pytest.raises(OSError):
            os.fstat(fd)  # the descriptor was closed, not leaked
    response = data_server.verified_download(artifact, sha256(artifact), 1, directory=tmp_path)
    response.background.func()  # releases the slot and the descriptor


def test_verified_download_closes_a_directory_descriptor(tmp_path):
    folder = tmp_path / "sub"
    folder.mkdir()
    fd = os.open(folder, os.O_RDONLY)
    with pytest.raises(HTTPException) as exc:
        data_server.verified_download(folder, "a" * 64, 0, directory=tmp_path, fd=fd)
    assert exc.value.status_code == 409
    with pytest.raises(OSError):
        os.fstat(fd)


def test_api_corrupt_session_db_and_snapshot_record_are_not_500(tmp_path, monkeypatch):
    day = "2026-01-05"
    db = tmp_path / f"kotak_full_{day}.db"
    db.write_bytes(b"not a database" * 100)
    db.with_suffix(".manifest.json").write_text(
        json.dumps({"finalized": True, "file": db.name, "sha256": "a" * 64, "size_bytes": 1400})
    )
    snaps = tmp_path / "s"
    snaps.mkdir()
    (snaps / f"kotak_full_{day}.snapshot.db").write_bytes(b"x")
    token = "z" * 64
    for k, v in {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "SNAPSHOT_DIR": str(snaps),
        "FILE_PREFIX": "kotak_full_",
        "DATA_API_TOKEN": token,
    }.items():
        monkeypatch.setenv(k, v)
    import data_server as api

    importlib.reload(api)
    c = TestClient(api.app, raise_server_exceptions=False)
    h = {"Authorization": f"Bearer {token}"}
    r = c.get(f"/v1/sessions/{day}/file", headers=h)
    assert r.status_code == 409 and "corrupt" in r.json()["detail"]
    for record in ("[]", "null", json.dumps({"sha256": "a" * 64, "size_bytes": "big"})):
        (snaps / f"kotak_full_{day}.snapshot.json").write_text(record)
        assert c.get(f"/v1/sessions/{day}/snapshot", headers=h).status_code in (404, 409), record


# --- Recorders: Login And Credentials ---


def test_recorders_load_dotenv_before_reading_settings():
    import angel_recorder
    import kotak_recorder

    source = open("recorder_common.py").read()
    assert source.index('load_dotenv(BASE / ".env")') < source.index("class Cfg")
    # Both brokers share the one settings object, so .env applies to them in the same way.
    assert kotak_recorder.config is angel_recorder.config is recorder_common.config


def test_kotak_login_refusal_is_distinguished_from_network_errors(monkeypatch):
    import kotak_recorder

    for key, value in {
        "KOTAK_CONSUMER_KEY": "k",
        "KOTAK_MOBILE_NUMBER": "+911",
        "KOTAK_UCC": "u",
        "KOTAK_MPIN": "1",
        "KOTAK_TOTP_SECRET": "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(kotak_recorder.time, "sleep", lambda _: None)

    class Refusing:
        def __init__(self, **_):
            pass

        def totp_login(self, **_):
            return {"error": "Invalid TOTP"}

    monkeypatch.setattr(kotak_recorder, "NeoAPI", Refusing)
    with pytest.raises(recorder_common.LoginRejected):
        kotak_recorder.get_authenticated_client()

    class Offline(Refusing):
        def totp_login(self, **_):
            raise ConnectionError("network down")

    monkeypatch.setattr(kotak_recorder, "NeoAPI", Offline)
    with pytest.raises(RuntimeError) as exc:
        kotak_recorder.get_authenticated_client()
    assert not isinstance(exc.value, recorder_common.LoginRejected)
    assert recorder_common.LOGIN_REJECTED_EXIT == 78


def test_a_refused_attempt_decides_the_outcome_even_if_the_next_times_out(monkeypatch):
    import kotak_recorder

    for key, value in {
        "KOTAK_CONSUMER_KEY": "k",
        "KOTAK_MOBILE_NUMBER": "+911",
        "KOTAK_UCC": "u",
        "KOTAK_MPIN": "1234",
        "KOTAK_TOTP_SECRET": "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(kotak_recorder.time, "sleep", lambda _: None)
    answers = iter([{"error": "Invalid MPIN 1234"}, ConnectionError("timed out")])

    class Client:
        def __init__(self, **_):
            pass

        def totp_login(self, **_):
            answer = next(answers)
            if isinstance(answer, Exception):
                raise answer
            return answer

    monkeypatch.setattr(kotak_recorder, "NeoAPI", Client)
    with pytest.raises(recorder_common.LoginRejected) as exc:
        kotak_recorder.get_authenticated_client()
    assert "Invalid MPIN" in str(exc.value) and "1234" not in str(exc.value)
    assert os.environ.get("NEO_LOG_FILE_ENABLED") == "false"  # the Neo SDK writes no log file


def test_refused_login_during_reconnect_stops_instead_of_retrying(monkeypatch):
    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    feed._stop = threading.Event()
    feed.fatal_error = None
    feed._close_ws = lambda: None
    feed._open = lambda on_ready: None

    def offline(_):
        raise ConnectionError("socket down")

    feed._run = offline
    calls = []

    def refuse():
        calls.append(1)
        raise recorder_common.LoginRejected("totp_validate failed: Invalid MPIN")

    monkeypatch.setattr(kotak_recorder, "get_authenticated_client", refuse)
    monkeypatch.setattr(recorder_common, "BACKOFF_SEC", (0, 0, 0, 0))
    assert feed._connect_with_backoff() is False
    assert calls == [1] and feed.login_refused and "Invalid MPIN" in feed.fatal_error


def test_only_credential_messages_count_as_refused_logins():
    import angel_recorder
    import kotak_recorder

    for module in (recorder_common,):
        assert module.credential_error("Invalid MPIN entered")
        assert module.credential_error(("Invalid totp", "AB1050"))
        assert not module.credential_error("Rate limit exceeded, invalid request count")
        assert not module.credential_error("Internal server error")
        assert not module.credential_error(None)


def test_credential_matching_uses_whole_words_and_ignores_temporary_errors():
    import angel_recorder
    import kotak_recorder

    temporary = [
        "gateway timeout mapping user session",
        "keeping connection alive failed",
        "dropping connection due to maintenance",
        "invalid response from upstream server",
        "Invalid API request",
    ]
    refused = [
        "Invalid MPIN",
        "Incorrect password",
        "OTP expired",
        "Account locked",
        "Unauthorized",
        "Invalid MPIN, please try again",
        "Account locked. Try again after 30 minutes",
        "Invalid UCC",
        "Invalid API Key",
        "Client Is Block For Trading",
    ]
    for module in (recorder_common,):
        assert not any(module.credential_error(m) for m in temporary)
        assert all(module.credential_error(m) for m in refused)
        assert (
            module.redact("bad key k1234 for user u-99", {"a": "k1234", "b": "u-99", "c": ""})
            == "bad key *** for user ***"
        )


# --- Recorders: Feeds (Kotak / Angel / OpenAlgo) ---


def test_broker_connect_attempts_are_bounded(monkeypatch):
    import angel_recorder
    import kotak_recorder

    for module, feed_class in (
        (kotak_recorder, kotak_recorder.FullDepthKotakFeed),
        (angel_recorder, angel_recorder.FullDepthAngelFeed),
    ):
        feed = feed_class.__new__(feed_class)
        feed._stop = threading.Event()
        feed._close_ws = lambda: None
        calls = {"count": 0}

        def fail(*_args, **_kwargs):
            calls["count"] += 1
            raise RuntimeError("offline")

        if module is kotak_recorder:
            feed._open = fail
            feed._run = lambda value, timeout=180: value
        else:
            feed._open = fail
        monkeypatch.setattr(module.config, "MAX_CONNECT_ATTEMPTS", 2)
        monkeypatch.setattr(recorder_common, "BACKOFF_SEC", (0,))
        assert feed._connect_with_backoff() is False
        assert calls["count"] == 2


def test_reconnect_exhaustion_sets_fatal_and_marks_gap_at_last_tick():
    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    feed.last_tick_ts = 123.0
    feed.tick_queue = queue.Queue()
    feed._stop = threading.Event()
    feed.fatal_error = None
    feed._close_ws = lambda: None
    feed._connect_with_backoff = lambda callback: False
    feed.reconnect()
    gap = feed.tick_queue.get_nowait()
    assert gap["type"] == "DISCONNECT" and gap["ts"] == 123.0
    assert feed._stop.is_set()
    assert "exhausted" in feed.fatal_error


def test_corrupt_nifty200_bytes_never_replace_the_cache(tmp_path, monkeypatch):
    good = "Company Name,Industry,Symbol,Series,ISIN Code\n" + "".join(f"C,I,S{i},EQ,X\n" for i in range(200))
    corrupt = SimpleNamespace(
        content=good.replace("S7,", "S\xe97,").encode("latin-1"), raise_for_status=lambda: None
    )
    monkeypatch.setattr(recorder_common.requests, "get", lambda *a, **k: corrupt)
    cache = tmp_path / "nifty200.csv"
    cache.write_text(good)
    os.utime(cache, (0, 0))  # stale: forces a refresh attempt
    assert "S7" in recorder_common.load_nifty200_symbols(cache) and cache.read_text() == good
    missing = tmp_path / "none.csv"
    symbols = recorder_common.load_nifty200_symbols(missing)  # no cache: used for this run only
    assert len(symbols) == 200 and not missing.exists()


def test_disconnect_after_silent_reconnect_is_stamped_at_the_reconnect():
    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    feed.last_tick_ts, feed._connected_at = 100.0, 250.0
    feed.tick_queue = queue.Queue()
    feed._stop = threading.Event()
    feed.fatal_error = None
    feed._close_ws = lambda: None
    feed._connect_with_backoff = lambda callback: False
    feed.reconnect()
    assert feed.tick_queue.get_nowait()["ts"] == 250.0


def test_disconnect_after_pre_open_connect_is_stamped_at_the_market_open():
    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    # Connected at 08:58, no tick yet, socket found dead after the 09:15 open.
    feed.last_tick_ts, feed._connected_at, feed._open_ts = 0.0, 9000.0, 10000.0
    feed.tick_queue = queue.Queue()
    feed._stop = threading.Event()
    feed.fatal_error = None
    feed._close_ws = lambda: None
    feed._connect_with_backoff = lambda callback: False
    feed.reconnect()
    assert feed.tick_queue.get_nowait()["ts"] == 10000.0


def test_broker_feed_non_finite_values_and_missing_volume_never_enter_carried_state():
    from kotak_recorder import FullDepthKotakFeed

    feed = FullDepthKotakFeed.__new__(FullDepthKotakFeed)
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    info = {"segment": "CASH", "symbol": "SBIN"}
    keys = ("ltp", "cum_vol", "atp", "best_bid", "best_ask", "oi", "prev_close", "day_high", "day_low")
    fields = lambda **kw: {k: kw.get(k) for k in keys}
    nan, inf = float("nan"), float("inf")
    feed.emit_tick("k", info, 1.0, fields(ltp=nan, cum_vol=5))  # no traded price yet: skipped
    assert feed.tick_queue.empty() and "k" not in feed.last_state
    feed.emit_tick("k", info, 2.0, fields(ltp=100.0, cum_vol=10, atp=99.5, best_bid=99.9, best_ask=100.1))
    feed.emit_tick("k", info, 3.0, fields(ltp=inf, cum_vol=None, atp=nan, best_bid=nan, best_ask=100.2))
    feed.emit_tick("k", info, 4.0, fields(ltp=None, cum_vol=12, atp=None))
    first, carried, later = (feed.tick_queue.get_nowait() for _ in range(3))
    assert (carried["ltp"], carried["cum_vol"], carried["atp"], carried["best_bid"]) == (100.0, 10, 99.5, 99.9)
    assert carried["best_ask"] == 100.2
    assert (later["ltp"], later["cum_vol"], later["atp"]) == (100.0, 12, 99.5)
    assert all(not (isinstance(v, float) and not math.isfinite(v)) for v in feed.last_state["k"].values())


def test_recorder_queues_fail_loudly_when_capacity_is_exhausted():
    import kotak_recorder
    import openalgo

    broker = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    broker.tick_queue = queue.Queue(maxsize=1)
    broker.tick_queue.put_nowait({"type": "TICK"})
    broker._stop = threading.Event()
    broker.fatal_error = None
    with pytest.raises(RuntimeError, match="queue full"):
        broker._enqueue({"type": "TICK"})
    assert broker._stop.is_set() and broker.fatal_error

    recorder = openalgo.Recorder.__new__(openalgo.Recorder)
    recorder.events = queue.Queue(maxsize=1)
    recorder.events.put_nowait({"type": "TICK"})
    recorder.stop = threading.Event()
    recorder.fatal_error = None
    with pytest.raises(RuntimeError, match="queue full"):
        recorder.emit({"type": "TICK"})
    assert recorder.stop.is_set() and recorder.fatal_error


def test_kotak_crossed_book_is_preserved_without_side_repair():
    from kotak_recorder import FullDepthKotakFeed

    feed = FullDepthKotakFeed.__new__(FullDepthKotakFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    feed._resolve = lambda _: "nse_cm:1"
    feed.token_to_info = {"nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1"}}
    feed.last_state = {}
    feed.last_tick_ts = 0
    feed.tick_queue = queue.Queue()
    message = SimpleNamespace(
        type="scrip",
        last_traded_price=100,
        volume_traded_today=10,
        average_trade_price=100,
        buy=[SimpleNamespace(price=101, quantity=5, orders=1)],
        sell=[SimpleNamespace(price=100, quantity=7, orders=2)],
        open_interest=0,
        close_price=99,
        high_price=102,
        low_price=98,
        last_update_time=1_700_000_000,
        total_buy_quantity=50,
        total_sell_quantity=70,
    )
    feed._on_message(message)
    recorded = feed.tick_queue.get_nowait()
    assert recorded["best_bid"] == 101
    assert recorded["best_ask"] == 100
    assert recorded["_depth"]["bids"][0]["price"] == 101
    assert recorded["_depth"]["asks"][0]["price"] == 100
    assert recorded["_depth"]["book_valid"] == 0


def test_kotak_feed_passes_ltq_and_bands_without_carry_forward():
    from kotak_recorder import FullDepthKotakFeed

    feed = FullDepthKotakFeed.__new__(FullDepthKotakFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    feed._resolve = lambda m: m.key
    feed.token_to_info = {
        "nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1"},
        "nse_cm:26000": {"segment": "INDEX", "symbol": "NIFTY 50", "token": "26000"},
    }
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    base = dict(
        type="scrip",
        key="nse_cm:1",
        last_traded_price=100,
        volume_traded_today=10,
        average_trade_price=100,
        buy=[SimpleNamespace(price=99.95, quantity=5, orders=1)],
        sell=[SimpleNamespace(price=100.05, quantity=7, orders=2)],
        open_interest=0,
        close_price=99,
        high_price=102,
        low_price=98,
        last_update_time=1,
        total_buy_quantity=5,
        total_sell_quantity=7,
    )
    feed._on_message(
        SimpleNamespace(**base, last_trade_qty=12, upper_circuit_limit=110.0, lower_circuit_limit=90.0)
    )
    feed._on_message(SimpleNamespace(**base))  # message without LTQ or band fields
    feed._on_message(
        SimpleNamespace(
            type="index",
            key="nse_cm:26000",
            last_traded_price=25000,
            close_price=1,
            high_price=1,
            low_price=1,
            upper_circuit_limit=1,
            lower_circuit_limit=1,
        )
    )
    a, b, idx = (feed.tick_queue.get_nowait() for _ in range(3))
    assert (a["last_traded_qty"], a["upper_circuit"], a["lower_circuit"]) == (12, 110.0, 90.0)
    assert (b["last_traded_qty"], b["upper_circuit"], b["lower_circuit"]) == (None, None, None)
    assert "upper_circuit" not in idx and "last_traded_qty" not in idx
    assert "last_traded_qty" not in feed.last_state["nse_cm:1"]  # not part of carried state


def test_kotak_subscribe_timeout_and_1980_epoch_expiry():
    import inspect

    import kotak_recorder

    assert inspect.signature(kotak_recorder.FullDepthKotakFeed._run).parameters["timeout"].default == 90
    expiry_2031 = dt.datetime(2031, 6, 26, 14, 30, tzinfo=IST).timestamp()
    row = {"lExpiryDate": str(int(expiry_2031 - kotak_recorder.FO_EPOCH_OFFSET))}
    assert kotak_recorder._expiry(row) == dt.date(2031, 6, 26)
    assert kotak_recorder._expiry({"lExpiryDate": str(int(expiry_2031))}) == dt.date(2031, 6, 26)


def test_kotak_malformed_expiry_skips_only_that_row():
    import kotak_recorder

    for value in (" ", "N/A", "1e400", str(10**20)):
        assert kotak_recorder._expiry({"lExpiryDate": value}) is None
    assert kotak_recorder._expiry({}) is None


def test_truncated_nifty200_download_never_replaces_the_cache(tmp_path, monkeypatch):
    import kotak_recorder

    cache = tmp_path / "nifty200.csv"
    good = "Company Name,Industry,Symbol,Series,ISIN Code\n" + "".join(f"C,I,S{i},EQ,X\n" for i in range(200))
    cache.write_text(good)
    os.utime(cache, (0, 0))  # stale: forces a refresh attempt
    short = SimpleNamespace(
        content=b"Company Name,Industry,Symbol,Series,ISIN Code\nC,I,ONLY,EQ,X\n",
        raise_for_status=lambda: None,
    )
    monkeypatch.setattr(kotak_recorder.requests, "get", lambda *a, **k: short)
    assert len(recorder_common.load_nifty200_symbols(str(cache))) == 200
    assert cache.read_text() == good


def test_angel_crossed_book_is_preserved_without_side_repair():
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    exchange_type = next(iter(angel_recorder.EXCH_NAME))
    key = f"{angel_recorder.EXCH_NAME[exchange_type]}:1"
    feed.token_to_info = {key: {"segment": "CASH", "symbol": "SBIN", "token": "1"}}
    feed.last_state = {}
    feed.last_tick_ts = 0
    feed.tick_queue = queue.Queue()
    feed._on_message(
        {
            "exchange_type": exchange_type,
            "token": "1",
            "last_traded_price": 10000,
            "volume_trade_for_the_day": 10,
            "average_traded_price": 10000,
            "closed_price": 9900,
            "high_price_of_the_day": 10200,
            "low_price_of_the_day": 9800,
            "best_5_buy_data": [{"price": 10100, "quantity": 5, "orders": 1}],
            "best_5_sell_data": [{"price": 10000, "quantity": 7, "orders": 2}],
            "exchange_timestamp": 1_700_000_000_123,
            "sequence_number": 4,
            "total_buy_quantity": 50,
            "total_sell_quantity": 70,
        }
    )
    recorded = feed.tick_queue.get_nowait()
    assert recorded["best_bid"] == 101
    assert recorded["best_ask"] == 100
    assert recorded["_depth"]["bids"][0]["price"] == 101
    assert recorded["_depth"]["asks"][0]["price"] == 100
    assert recorded["_depth"]["book_valid"] == 0


def test_angel_feed_converts_band_paise_and_never_carries_ltq():
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    exchange_type = next(iter(angel_recorder.EXCH_NAME))
    key = f"{angel_recorder.EXCH_NAME[exchange_type]}:1"
    feed.token_to_info = {key: {"segment": "CASH", "symbol": "SBIN", "token": "1"}}
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    base = {
        "exchange_type": exchange_type,
        "token": "1",
        "last_traded_price": 10000,
        "volume_trade_for_the_day": 10,
        "average_traded_price": 10000,
        "closed_price": 9900,
        "high_price_of_the_day": 10200,
        "low_price_of_the_day": 9800,
        "best_5_buy_data": [{"price": 9995, "quantity": 5, "orders": 1}],
        "best_5_sell_data": [{"price": 10005, "quantity": 7, "orders": 2}],
    }
    feed._on_message(
        {**base, "last_traded_quantity": 15, "upper_circuit_limit": 11005, "lower_circuit_limit": 9005}
    )
    feed._on_message({**base})
    a, b = feed.tick_queue.get_nowait(), feed.tick_queue.get_nowait()
    assert (a["last_traded_qty"], a["upper_circuit"], a["lower_circuit"]) == (15, 110.05, 90.05)
    assert (b["last_traded_qty"], b["upper_circuit"], b["lower_circuit"]) == (None, None, None)


def test_angel_unreadable_band_keeps_the_tick_and_its_book():
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed._open_ts, feed._close_ts = 0, float("inf")
    exchange_type = next(iter(angel_recorder.EXCH_NAME))
    key = f"{angel_recorder.EXCH_NAME[exchange_type]}:1"
    feed.token_to_info = {key: {"segment": "CASH", "symbol": "SBIN", "token": "1"}}
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    feed._on_message(
        {
            "exchange_type": exchange_type,
            "token": "1",
            "last_traded_price": 10000,
            "volume_trade_for_the_day": 10,
            "best_5_buy_data": [{"price": 9995, "quantity": 5, "orders": 1}],
            "best_5_sell_data": [{"price": 10005, "quantity": 7, "orders": 2}],
            "upper_circuit_limit": "",
            "lower_circuit_limit": "N/A",
        }
    )
    tick = feed.tick_queue.get_nowait()
    assert (tick["ltp"], tick["upper_circuit"], tick["lower_circuit"]) == (100.0, None, None)
    assert tick["_depth"] is not None
    for upper, lower in ((True, False), ([], {})):
        feed._on_message(
            {
                "exchange_type": exchange_type,
                "token": "1",
                "last_traded_price": 10000,
                "volume_trade_for_the_day": 11,
                "upper_circuit_limit": upper,
                "lower_circuit_limit": lower,
            }
        )
        tick = feed.tick_queue.get_nowait()
        assert (tick["upper_circuit"], tick["lower_circuit"]) == (None, None)


def test_angel_compact_fallback_accepts_only_exact_index_frame():
    import angel_recorder

    class BrokenParser:
        def _parse_binary_data(self, data):
            raise __import__("struct").error("truncated")

    parser = BrokenParser()
    bad = bytearray(51)
    bad[1] = angel_recorder.SmartWebSocketV2.NSE_CM
    bad[2:3] = b"1"
    with pytest.raises(__import__("struct").error):
        angel_recorder._parse(parser, bytes(bad))

    good = bytearray(51)
    good[0] = 2
    good[1] = angel_recorder.SmartWebSocketV2.NSE_CM
    token = angel_recorder.INDEX_TOKEN.encode()
    good[2 : 2 + len(token)] = token
    __import__("struct").pack_into("<q", good, 43, 2500000)
    parsed = angel_recorder._parse(parser, bytes(good))
    assert parsed["token"] == angel_recorder.INDEX_TOKEN
    assert parsed["last_traded_price"] == 2500000


def test_angel_sdk_logs_never_reach_a_file(tmp_path, monkeypatch):
    import logzero
    import angel_recorder

    monkeypatch.chdir(tmp_path)
    logzero.logfile(str(tmp_path / "app.log"), loglevel=logging.ERROR)  # what the SDK constructor does
    angel_recorder.silence_sdk_logs()
    logzero.logger.error("Request: {'password': '1234', 'totp': '999999'}")
    assert not (tmp_path / "app.log").exists() or "1234" not in (tmp_path / "app.log").read_text()


def test_angel_feed_connection_verifies_tls(monkeypatch):
    import angel_recorder

    captured = {}

    class FakeApp:
        def __init__(self, url, **kwargs):
            captured["url"] = url

        def run_forever(self, sslopt=None, **kwargs):
            captured["sslopt"] = sslopt

    monkeypatch.setattr(angel_recorder.websocket, "WebSocketApp", FakeApp)
    ws = SimpleNamespace(
        auth_token="Bearer x",
        api_key="k",
        client_code="c",
        feed_token="f",
        ROOT_URI="wss://smartapisocket.angelone.in/smart-stream",
        HEART_BEAT_INTERVAL=10,
        _on_open=None,
        _on_error=None,
        _on_close=None,
        _on_data=None,
        _on_ping=None,
        _on_pong=None,
    )
    angel_recorder.FullDepthAngelFeed._run_ws(ws)
    assert captured["sslopt"]["cert_reqs"] == ssl.CERT_REQUIRED and captured["sslopt"]["check_hostname"]


def test_angel_ignores_late_open_of_a_replaced_socket():
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed._ws = object()
    feed._on_ready = lambda: (_ for _ in ()).throw(AssertionError("must not queue RECONNECT"))
    feed._opened = threading.Event()
    feed._handle_open(object())
    assert not feed._opened.is_set()


def test_openalgo_callback_queues_and_main_thread_writes(tmp_path, monkeypatch):
    import openalgo

    recorder = openalgo.Recorder.__new__(openalgo.Recorder)
    recorder.events = __import__("queue").Queue()
    recorder.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    recorder.last_state = {}
    recorder.warned_missing_ltp = set()
    recorder.warned_unknown = set()
    recorder.last_market_ts = 0.0
    recorder.subscription_ready = True
    recorder.connection_had_data = False
    recorder.writer = FullDepthWriter(tmp_path / "openalgo_full_2026-01-01.db", "OPENALGO", flush_size=1)
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    payload = json.dumps(
        {
            "type": "market_data",
            "exchange": "NSE",
            "symbol": "SBIN",
            "data": {
                "ltp": 100.0,
                "volume": 10,
                "timestamp": 1_700_000_000_123,
                "total_buy_qty": 123,
                "total_sell_qty": 456,
                "depth": {
                    "buy": [{"price": 99.95, "quantity": 5, "orders": 1}],
                    "sell": [{"price": 100.05, "quantity": 7, "orders": 2}],
                },
            },
        }
    )
    errors = []

    def callback():
        try:
            recorder.on_message(None, payload)
        except Exception as exc:  # pragma: no cover - assertion reports the original error
            errors.append(exc)

    thread = threading.Thread(target=callback)
    thread.start()
    thread.join()
    assert errors == []
    assert recorder.events.qsize() == 1
    assert recorder.drain() == 1
    recorder.writer.close()

    conn = sqlite3.connect(recorder.writer.path)
    assert conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0] == 1
    depth = conn.execute(
        "SELECT exchange_ts,total_buy_qty,total_sell_qty,bid_price_1,ask_price_1 FROM depth5"
    ).fetchone()
    conn.close()
    assert depth == (1700000000.123, 123, 456, 99.95, 100.05)


def test_openalgo_event_reads_ltq_and_band_aliases(tmp_path, monkeypatch):
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = __import__("queue").Queue()
    rec.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    msg = lambda data: {"type": "market_data", "exchange": "NSE", "symbol": "SBIN", "data": data}
    a = rec._market_event(msg({"ltp": 100, "ltq": 9, "upper_circuit_limit": 110, "lower_circuit_limit": 90}))
    b = rec._market_event(msg({"ltp": 100.05, "last_traded_quantity": 4, "upper_band": 111, "lcl": 91}))
    c = rec._market_event(msg({"ltp": 100.1}))
    assert (a["last_traded_qty"], a["upper_circuit"], a["lower_circuit"]) == (9, 110, 90)
    assert (b["last_traded_qty"], b["upper_circuit"], b["lower_circuit"]) == (4, 111, 91)
    assert (c["last_traded_qty"], c["upper_circuit"], c["lower_circuit"]) == (None, None, None)
    rec.info[("NSE_INDEX", "NIFTY")] = {"exchange": "NSE_INDEX", "symbol": "NIFTY", "segment": "INDEX"}
    idx = rec._market_event(
        {"type": "market_data", "exchange": "NSE_INDEX", "symbol": "NIFTY", "data": {"ltp": 25000, "ltq": 75}}
    )
    assert idx["last_traded_qty"] is None


def test_openalgo_non_finite_values_never_enter_carried_state(monkeypatch):
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = queue.Queue()
    rec.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    msg = lambda data: {"type": "market_data", "exchange": "NSE", "symbol": "SBIN", "data": data}
    a = rec._market_event(msg({"ltp": 100, "atp": 99.5, "volume": 10}))
    b = rec._market_event(msg({"ltp": "NaN", "atp": float("inf"), "volume": 1e30, "oi": "nan"}))
    assert (b["ltp"], b["atp"], b["cum_vol"], b["oi"]) == (100.0, 99.5, 10, 0)
    assert all(not (isinstance(v, float) and v != v) for v in rec.last_state[("NSE", "SBIN")].values())
    assert a["ltp"] == 100.0


def test_negative_oi_is_never_carried_into_later_ticks(tmp_path, monkeypatch):
    import openalgo
    from kotak_recorder import FullDepthKotakFeed

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = queue.Queue()
    rec.info = {("NFO", "SBINFUT"): {"exchange": "NFO", "symbol": "SBINFUT", "segment": "FUT"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    msg = lambda data: {"type": "market_data", "exchange": "NFO", "symbol": "SBINFUT", "data": data}
    rec._market_event(msg({"ltp": 800, "volume": 10, "oi": 500}))
    bad = rec._market_event(msg({"ltp": 801, "volume": -3, "oi": -5}))
    later = rec._market_event(msg({"ltp": 802, "volume": 12}))  # partial packet without OI
    assert (bad["oi"], bad["cum_vol"], later["oi"], later["cum_vol"]) == (500, 10, 500, 12)

    feed = FullDepthKotakFeed.__new__(FullDepthKotakFeed)
    feed.last_state, feed.last_tick_ts, feed.tick_queue = {}, 0, queue.Queue()
    info = {"segment": "FUT", "symbol": "SBIN"}
    keys = ("ltp", "cum_vol", "atp", "best_bid", "best_ask", "oi", "prev_close", "day_high", "day_low")
    fields = lambda **kw: {k: kw.get(k) for k in keys}
    feed.emit_tick("k", info, 1.0, fields(ltp=800.0, cum_vol=10, oi=500))
    feed.emit_tick("k", info, 2.0, fields(ltp=801.0, cum_vol=11, oi=-5))
    feed.emit_tick("k", info, 3.0, fields(ltp=802.0, cum_vol=12))
    ticks = [feed.tick_queue.get_nowait() for _ in range(3)]
    assert [t["oi"] for t in ticks] == [500, 500, 500]

    w = FullDepthWriter(tmp_path / "kotak_full_2026-01-05.db", "KOTAK", flush_size=1)
    assert all(w.add({**t, "ts": 1000.0 + n}) is not None for n, t in enumerate(ticks))
    w.close()


def test_openalgo_malformed_packets_become_warnings_and_stale_close_is_ignored(monkeypatch):
    import openalgo

    assert openalgo.epoch_seconds(float("inf")) is None and openalgo.epoch_seconds("nan") is None
    assert openalgo.levels([{"price": "100.5", "quantity": "12.0", "orders": 2}])[0]["quantity"] == 12
    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = queue.Queue()
    rec.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    bad = {
        "type": "market_data",
        "exchange": "NSE",
        "symbol": "SBIN",
        "data": {"ltp": 100, "depth": {"buy": [{"price": 99, "quantity": "abc"}]}},
    }
    rec.on_message(None, json.dumps(bad))
    warning = rec.events.get_nowait()
    assert warning["type"] == "FEED_WARNING" and "NSE:SBIN" in warning["message"]
    rec.ws, rec.stop, rec.stale_disconnect_queued = object(), threading.Event(), False
    rec.on_close(object(), None, None)  # close of an older socket
    assert rec.events.empty()


def test_openalgo_rejects_plaintext_remote_url_and_partial_subscription_ack():
    import openalgo

    assert openalgo.validate_ws_url("ws://127.0.0.1:8765")
    assert openalgo.validate_ws_url("wss://market.example.com/ws")
    with pytest.raises(ValueError, match="only on loopback"):
        openalgo.validate_ws_url("ws://10.20.0.4:8765")

    recorder = openalgo.Recorder.__new__(openalgo.Recorder)
    recorder.events = queue.Queue()
    recorder.pending_subscriptions = {"depth-0": 2}
    recorder.subscription_ready = False
    recorder.failure_reason = None

    class Socket:
        closed = False

        def close(self):
            self.closed = True

    socket = Socket()
    recorder.on_message(
        socket,
        json.dumps(
            {
                "type": "subscribe",
                "status": "success",
                "request_id": "depth-0",
                "subscriptions": [{"symbol": "AAA", "status": "success"}],
            }
        ),
    )
    assert socket.closed
    assert not recorder.subscription_ready
    assert "subscription failed" in recorder.failure_reason
    assert recorder.events.get_nowait()["type"] == "SUBSCRIPTION_ERROR"


def test_openalgo_non_object_messages_and_malformed_acks_do_not_raise():
    import openalgo

    recorder = openalgo.Recorder.__new__(openalgo.Recorder)
    recorder.events = queue.Queue()
    recorder.subscription_ready, recorder.failure_reason = False, None

    class Socket:
        closed = False

        def close(self):
            self.closed = True

    for raw in ("[]", "null", "123", '"hello"'):
        recorder.on_message(Socket(), raw)
        assert recorder.events.get_nowait()["type"] == "FEED_WARNING"
    for subscriptions in (["bad"], "bad", [None]):
        recorder.pending_subscriptions = {"depth-0": 1}
        socket = Socket()
        ack = {"type": "subscribe", "status": "success", "request_id": "depth-0", "subscriptions": subscriptions}
        recorder.on_message(socket, json.dumps(ack))
        assert socket.closed and not recorder.subscription_ready
        assert recorder.events.get_nowait()["type"] == "SUBSCRIPTION_ERROR"


def test_openalgo_typeless_error_frame_fails_fast():
    import openalgo

    r = openalgo.Recorder.__new__(openalgo.Recorder)
    r.events = queue.Queue()
    r.failure_reason = None

    class Socket:
        closed = False

        def close(self):
            self.closed = True

    s = Socket()
    r.on_message(s, json.dumps({"status": "error", "message": "Invalid API key"}))
    assert s.closed and "Invalid API key" in r.failure_reason
    assert r.events.get_nowait()["type"] == "FEED_ERROR"


def test_openalgo_nan_depth_price_is_an_empty_level_and_ack_timer_starts_after_last_batch(monkeypatch):
    import openalgo

    assert openalgo.levels([{"price": "NaN", "quantity": 5}])[0]["price"] == 0.0
    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.items = [{"exchange": "NSE", "symbol": f"S{i}"} for i in range(250)]
    sent = []
    rec.ws = SimpleNamespace(send=sent.append)
    monkeypatch.setattr(openalgo.time, "sleep", lambda _: None)
    before = time.time()
    rec.subscribe()
    assert len(sent) == 3 and rec.subscribed_at >= before


def test_login_retry_uses_a_fresh_totp_window(monkeypatch):
    clock = {"t": 30 * 1000 + 5.0}
    monkeypatch.setattr(recorder_common.time, "time", lambda: clock["t"])
    monkeypatch.setattr(recorder_common.time, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    windows = []

    def attempt():
        windows.append(int(clock["t"] // 30))
        if len(windows) < 3:
            raise RuntimeError("timeout")  # the broker may already have used this code
        return "client"

    assert recorder_common.login("X", {}, attempt, attempts=3) == "client"
    assert len(set(windows)) == 3  # no TOTP code is sent twice


def test_watchdog_reopens_a_dead_socket_before_the_open_but_ignores_pre_open_silence():
    calls = []

    class Stop:
        def __init__(self):
            self.n = 0

        def wait(self, _):
            self.n += 1
            return self.n > 1  # one watchdog round

    for dead, expected in ((True, 1), (False, 0)):
        feed = recorder_common.BrokerFeed.__new__(recorder_common.BrokerFeed)
        now_ts = time.time()
        feed._stop, feed._open_ts, feed._close_ts = Stop(), now_ts + 3600, now_ts + 7200  # 1 h before open
        feed.last_tick_ts, feed._connected_at = 0.0, now_ts - 3600  # silent for an hour: normal pre-open
        feed._heartbeat = lambda current: None
        feed._is_dead = lambda dead=dead: dead
        calls.clear()
        feed.reconnect = lambda: calls.append(1)
        feed._watch()
        assert len(calls) == expected


def test_failed_subscribe_does_not_count_the_outage_twice(monkeypatch):
    import angel_recorder

    clock = {"t": 1000.0}
    monkeypatch.setattr(angel_recorder.time, "time", lambda: clock["t"])
    monkeypatch.setattr(angel_recorder.time, "sleep", lambda s: None)
    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed.tick_queue, feed._stop, feed.fatal_error = queue.Queue(), threading.Event(), None
    feed.last_tick_ts, feed._connected_at, feed._open_ts = 1000.0, 0.0, 0.0
    feed._opened = threading.Event()
    feed.token_to_info = {"nse_cm:1": {"segment": "CASH", "exch_seg": "nse_cm", "token": "1"}}
    feed._close_ws = lambda: None

    def broken_subscribe(*_):
        raise RuntimeError("subscribe refused")

    def connect(on_ready):
        feed._on_ready = on_ready
        for subscribe, at in ((broken_subscribe, 1010.0), (lambda *_: None, 1030.0)):
            clock["t"] = at
            feed._ws = SimpleNamespace(subscribe=subscribe)
            feed._handle_open(feed._ws)
        return True

    feed._connect_with_backoff = connect
    feed.reconnect()
    events = [feed.tick_queue.get_nowait() for _ in range(feed.tick_queue.qsize())]
    assert [e["type"] for e in events] == ["DISCONNECT", "RECONNECT", "DISCONNECT", "RECONNECT"]
    assert sum(e["gap_sec"] for e in events if e["type"] == "RECONNECT") == 30.0  # 1000 -> 1030


def test_book_with_one_empty_side_has_no_best_price_on_that_side(monkeypatch):
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events = queue.Queue()
    rec.info = {("NSE", "SBIN"): {"exchange": "NSE", "symbol": "SBIN", "segment": "CASH"}}
    rec.last_state, rec.warned_missing_ltp, rec.warned_unknown = {}, set(), set()
    rec.last_market_ts, rec.subscription_ready, rec.connection_had_data = 0.0, True, False
    monkeypatch.setattr(openalgo, "MARKET_OPEN", "00:00")
    monkeypatch.setattr(openalgo, "MARKET_CLOSE", "23:59")
    msg = lambda data: {"type": "market_data", "exchange": "NSE", "symbol": "SBIN", "data": data}
    level = lambda price: [{"price": price, "quantity": 5, "orders": 1}]
    rec._market_event(msg({"ltp": 100, "depth": {"buy": level(99.9), "sell": level(100.1)}}))
    upper = rec._market_event(msg({"ltp": 101, "depth": {"buy": level(101), "sell": []}}))  # no sellers
    assert (upper["best_bid"], upper["best_ask"]) == (101.0, 0.0)
    no_book = rec._market_event(msg({"ltp": 101}))  # a packet without a book keeps the last quote
    assert (no_book["best_bid"], no_book["best_ask"]) == (101.0, 0.0)

    import kotak_recorder

    feed = kotak_recorder.FullDepthKotakFeed.__new__(kotak_recorder.FullDepthKotakFeed)
    feed.token_to_info = {
        "nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1", "exch_seg": "nse_cm"}
    }
    feed._alias, feed.last_state = {}, {}
    feed.in_market = lambda ts: True
    seen = []
    feed.emit_tick = lambda key, info, ts, new, extras=None, depth=None: seen.append(new)
    lvl = SimpleNamespace(price=99.5, quantity=5, orders=1)
    m = SimpleNamespace(
        type="scrip",
        exchange_segment="nse_cm",
        instrument_token="1",
        buy=[lvl],
        sell=[],
        last_traded_price=99.5,
        volume_traded_today=10,
        average_trade_price=99.5,
        open_interest=0,
        close_price=99,
        high_price=100,
        low_price=99,
    )
    feed._on_message(m)
    assert (seen[0]["best_bid"], seen[0]["best_ask"]) == (99.5, 0.0)


def test_openalgo_failed_reconnect_attempt_adds_no_second_disconnect():
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.events, rec.stop, rec.stale_disconnect_queued = queue.Queue(), threading.Event(), False
    rec.ws = object()
    rec.authenticated, rec.disconnect_since = True, None
    rec.on_close(rec.ws)  # the live connection drops
    first = rec.disconnect_since
    assert rec.events.get_nowait()["type"] == "DISCONNECT"
    rec.ws = object()  # a reconnect attempt that never authenticates
    rec.on_close(rec.ws)
    assert rec.events.empty() and rec.disconnect_since == first  # the gap still starts at the drop


def test_openalgo_callbacks_of_a_replaced_socket_change_nothing():
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    rec.ws, old = object(), SimpleNamespace(close=lambda: (_ for _ in ()).throw(AssertionError("closed")))
    rec.stop, rec.stale_disconnect_queued = threading.Event(), False
    rec.authenticated, rec.socket_open_at, rec.failure_reason = True, 99.0, None
    emitted = []
    rec.emit = emitted.append
    rec.on_message(old, json.dumps({"type": "auth", "status": "error", "message": "old socket"}))
    rec.on_open(old)
    rec.on_error(old, "old socket error")
    rec.on_close(old)
    assert emitted == [] and rec.failure_reason is None and rec.socket_open_at == 99.0 and rec.authenticated
    with pytest.raises(ValueError):
        openalgo.whole(True)  # a boolean is not a quantity


def test_angel_non_finite_circuit_limit_is_absent(monkeypatch):
    import angel_recorder

    feed = angel_recorder.FullDepthAngelFeed.__new__(angel_recorder.FullDepthAngelFeed)
    feed.token_to_info = {
        "nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1", "exch_seg": "nse_cm"}
    }
    feed.in_market = lambda ts: True
    seen = []
    feed.emit_tick = lambda key, info, ts, new, extras=None, depth=None: seen.append(extras)
    packet = {
        "exchange_type": angel_recorder.EXCH_TYPE["nse_cm"],
        "token": "1",
        "last_traded_price": 10000,
        "upper_circuit_limit": "inf",
        "lower_circuit_limit": "nan",
    }
    feed._on_message(packet)
    assert seen[0]["upper_circuit"] is None and seen[0]["lower_circuit"] is None


def test_boolean_timestamps_and_numbers_are_not_read_as_one():
    import kotak_recorder
    import openalgo

    assert openalgo.epoch_seconds(True) is None and openalgo.epoch_seconds(1735689600) == 1735689600
    assert kotak_recorder._expiry({"lExpiryDate": True}) is None
    assert eod_loader.number(True, int) is None and eod_loader.number("12", int) == 12


def test_market_times_without_a_leading_zero_are_understood(tmp_path, monkeypatch, capsys):
    import telegram_notify as tn

    monkeypatch.setenv("FULL_DEPTH_MARKET_OPEN", "9:15")
    monkeypatch.setenv("FULL_DEPTH_MARKET_CLOSE", "soon")
    settings = tn.Settings()
    assert (settings.market_open, settings.market_close) == ("09:15", "15:30")
    assert "FULL_DEPTH_MARKET_CLOSE='soon' is not HH:MM" in capsys.readouterr().out
    assert data_server.padded_hhmm("9:15", "09:15") == "09:15"
    assert data_server.padded_hhmm("bad", "15:30") == "15:30"


def test_openalgo_symbol_cache_rejects_bad_body_and_keeps_good_cache(tmp_path, monkeypatch):
    import openalgo

    monkeypatch.setattr(openalgo, "BASE", tmp_path)
    good = "Company Name,Industry,Symbol,Series,ISIN Code\n" + "\n".join(
        f"C{i},I,SYM{i},EQ,X{i}" for i in range(200)
    )
    cache = tmp_path / "data/nifty200.csv"
    cache.parent.mkdir()
    cache.write_text(good)
    os.utime(cache, (0, 0))  # stale: forces a refresh attempt

    class Html:
        content = b"<html>blocked</html>"

        def raise_for_status(self):
            return None

    monkeypatch.setattr(recorder_common.requests, "get", lambda *a, **k: Html())
    rows = openalgo.nifty200()
    assert len(rows) == 200 and cache.read_text() == good  # an HTML error page does not replace the cache


def test_openalgo_rejects_cross_exchange_key_collision(tmp_path, monkeypatch):
    import openalgo

    csv_file = tmp_path / "inst.csv"
    csv_file.write_text("exchange,symbol,segment\nNSE,SBIN,CASH\nBSE,SBIN,CASH\n")
    monkeypatch.setenv("OPENALGO_INSTRUMENTS_FILE", str(csv_file))
    with pytest.raises(ValueError, match="distinct segment"):
        openalgo.instruments()
    csv_file.write_text("exchange,symbol,segment\nNSE,SBIN,CASH\nBSE,SBIN,BSE_CASH\n")
    assert len(openalgo.instruments()) == 2


def test_openalgo_refuses_stale_timer_above_publication_grace(monkeypatch):
    import openalgo

    monkeypatch.setattr(openalgo, "API_KEY", "k" * 16)
    monkeypatch.setattr(openalgo, "STALE_SEC", 39.0)
    with pytest.raises(ValueError, match="SUMMARY_IDLE_GRACE_SEC"):
        openalgo.Recorder()


def test_openalgo_pre_open_connect_is_not_stale_at_market_open():
    import openalgo

    rec = openalgo.Recorder.__new__(openalgo.Recorder)
    open_ts = openalgo.today_ts(openalgo.MARKET_OPEN)
    # Connected and subscribed at 08:58; no packet arrives before the open.
    rec.subscription_ready, rec.connected_at, rec.last_market_ts = True, open_ts - 17 * 60, 0.0
    assert rec.stale_gap_start(open_ts - 60) is None  # before the open
    assert rec.stale_gap_start(open_ts + 0.5) is None  # silence is counted from the open
    assert rec.stale_gap_start(open_ts + openalgo.STALE_SEC + 1) == open_ts
    rec.last_market_ts = open_ts + 10
    assert rec.stale_gap_start(open_ts + openalgo.STALE_SEC + 1) is None
    assert rec.stale_gap_start(open_ts + 11 + openalgo.STALE_SEC) == open_ts + 10
    rec.subscription_ready = False
    assert rec.stale_gap_start(open_ts + 3600) is None


def test_run_recorder_records_until_stop_and_exits_78_on_refusal(tmp_path, monkeypatch):
    monday_morning = dt.datetime(2026, 1, 5, 10, 0, tzinfo=recorder_common.IST)
    monkeypatch.setattr(recorder_common, "now", lambda: monday_morning)
    monkeypatch.setattr(recorder_common.config, "DATA_DIR", str(tmp_path))
    monkeypatch.setenv("RECORDINGS_DIR", str(tmp_path / "rec"))
    monkeypatch.setattr(recorder_common.signal, "signal", lambda *args: None)  # keep pytest's handlers
    info = {"nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1"}}

    class Feed(recorder_common.BrokerFeed):
        BROKER = "Fake"
        refuse = False

        def _connect(self, on_ready=None):
            for n in range(5):
                self.emit_tick(
                    "nse_cm:1",
                    info["nse_cm:1"],
                    1767587400 + n,
                    {
                        "ltp": 100 + n,
                        "cum_vol": n,
                        "atp": 100,
                        "best_bid": 99.95,
                        "best_ask": 100.05,
                        "oi": 0,
                        "prev_close": 99,
                        "day_high": 105,
                        "day_low": 98,
                    },
                )
            if self.refuse:
                self.login_refused, self.fatal_error = True, "Invalid MPIN"
            self._stop.set()  # the loop ends; the finally block still writes every queued tick

        def _close_ws(self):
            pass

        def _is_dead(self):
            return False

    recorder_common.run_recorder("Fake", "FAKE", lambda: object(), lambda client: (info, {}), Feed)
    db = tmp_path / "rec" / "fake_full_2026-01-05.db"
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0] == 5
    events = [r[0] for r in conn.execute("SELECT event_type FROM feed_events ORDER BY id")]
    conn.close()
    assert events[0] == "CONNECT" and events[-1] == "SESSION_END"

    Feed.refuse = True
    with pytest.raises(SystemExit) as exc:
        recorder_common.run_recorder("Fake", "FAKE", lambda: object(), lambda client: (info, {}), Feed)
    assert exc.value.code == recorder_common.LOGIN_REJECTED_EXIT

    def refused_login():
        raise recorder_common.LoginRejected("Invalid MPIN")

    with pytest.raises(SystemExit) as exc:
        recorder_common.run_recorder("Fake", "FAKE", refused_login, lambda client: (info, {}), Feed)
    assert exc.value.code == recorder_common.LOGIN_REJECTED_EXIT

    (tmp_path / "nse_holidays.txt").write_text("2026-01-05\n")
    recorder_common.run_recorder("Fake", "FAKE", refused_login, lambda client: (info, {}), Feed)  # no login


# --- EOD Loader And Holiday Lists ---


def test_eod_fetch_keeps_all_eq_and_rejects_partial(monkeypatch):
    csv_text = """SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,DELIV_PER,PREV_CLOSE,LAST_PRICE,AVG_PRICE,TURNOVER_LACS,NO_OF_TRADES
AAA,EQ,01-Jan-2026,10,11,9,10.5,1000,500,50
BBB,EQ,01-Jan-2026,20,21,19,20.5,2000,1000,50
INDEX,IN,01-Jan-2026,1,1,1,1,1,,
"""

    class Response:
        status_code = 200
        content = csv_text.encode()

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader.requests, "get", lambda *args, **kwargs: Response())
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 2)
    rows = eod_loader.fetch(dt.date(2026, 1, 1))
    assert [row[1] for row in rows] == ["AAA", "BBB"] and rows[0][2] == "EQ"
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 3)
    with pytest.raises(ValueError, match="partial NSE EQ"):
        eod_loader.fetch(dt.date(2026, 1, 1))


def test_eod_fetch_rejects_high_below_low_and_delivery_above_traded(monkeypatch):
    header = "SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,DELIV_PER,PREV_CLOSE,LAST_PRICE,AVG_PRICE,TURNOVER_LACS,NO_OF_TRADES\n"
    body = {"text": ""}

    class Response:
        status_code = 200

        @property
        def content(self):
            return (header + body["text"]).encode()

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader.requests, "get", lambda *args, **kwargs: Response())
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    day = dt.date(2026, 1, 1)
    body["text"] = "AAA,EQ,01-Jan-2026,10,11,9,10.5,1000,1000,100\n"  # delivery == traded is valid
    assert len(eod_loader.fetch(day)) == 1
    body["text"] = "AAA,EQ,01-Jan-2026,10,10.0000000001,10.0000000005,10,1000,500,50\n"  # rounding only
    assert len(eod_loader.fetch(day)) == 1
    body["text"] = "AAA,EQ,01-Jan-2026,10,9,11,10.5,1000,500,50\n"
    with pytest.raises(ValueError, match="high 9.0 below low 11.0"):
        eod_loader.fetch(day)
    body["text"] = "AAA,EQ,01-Jan-2026,10,11,9,10.5,1000,1001,100\n"
    with pytest.raises(ValueError, match="delivers 1001 of 1000 traded"):
        eod_loader.fetch(day)
    body["text"] = "AAA,EQ,01-Jan-2026,12,11,9,10.5,1000,500,50\n"
    with pytest.raises(ValueError, match="open 12.0 outside low 9.0 - high 11.0"):
        eod_loader.fetch(day)
    body["text"] = "AAA,EQ,01-Jan-2026,10,11,9,8.5,1000,500,50\n"
    with pytest.raises(ValueError, match="close 8.5 outside"):
        eod_loader.fetch(day)
    body["text"] = "AAA,EQ,01-Jan-2026,11.0000000001,11,9,9,1000,500,50\n"  # rounding at the edge
    assert len(eod_loader.fetch(day)) == 1


def test_eod_fetch_rejects_malformed_date_and_delivery(monkeypatch):
    template = """SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,DELIV_PER,PREV_CLOSE,LAST_PRICE,AVG_PRICE,TURNOVER_LACS,NO_OF_TRADES
AAA,EQ,{date},10,11,9,10.5,1000,{qty},{pct}
"""

    class Response:
        status_code = 200

        def __init__(self, text):
            self.content = text.encode()

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(
        eod_loader.requests,
        "get",
        lambda *args, **kwargs: Response(template.format(date="bad-date", qty=500, pct=50)),
    )
    with pytest.raises(ValueError, match="incomplete required EOD row"):
        eod_loader.fetch(dt.date(2026, 1, 1))

    monkeypatch.setattr(
        eod_loader.requests,
        "get",
        lambda *args, **kwargs: Response(template.format(date="01-Jan-2026", qty="", pct="50")),
    )
    with pytest.raises(ValueError, match="invalid delivery EOD row"):
        eod_loader.fetch(dt.date(2026, 1, 1))  # one delivery column blank, the other set
    monkeypatch.setattr(
        eod_loader.requests,
        "get",
        lambda *args, **kwargs: Response(template.format(date="01-Jan-2026", qty="-", pct="-")),
    )
    row = eod_loader.fetch(dt.date(2026, 1, 1))[0]  # both blank: NSE does this for a thinly traded EQ row
    assert row[-2:] == (None, None)


def test_eod_fetch_rejects_non_finite_numbers(monkeypatch):
    class Response:
        status_code = 200

        def __init__(self, row):
            header = (
                "SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,"
                "TTL_TRD_QNTY,DELIV_QTY,DELIV_PER,PREV_CLOSE,LAST_PRICE,AVG_PRICE,TURNOVER_LACS,NO_OF_TRADES\n"
            )
            self.content = (header + row + "\n").encode()

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(
        eod_loader.requests,
        "get",
        lambda *args, **kwargs: Response("AAA,EQ,01-Jan-2026,nan,11,9,10,100,50,50"),
    )
    with pytest.raises(ValueError, match="non-finite"):
        eod_loader.fetch(dt.date(2026, 1, 1))

    monkeypatch.setattr(
        eod_loader.requests,
        "get",
        lambda *args, **kwargs: Response("AAA,EQ,01-Jan-2026,10,11,9,10,100,50,inf"),
    )
    with pytest.raises(ValueError, match="invalid delivery"):
        eod_loader.fetch(dt.date(2026, 1, 1))


FULL_BHAV_HEADER = (
    "SYMBOL, SERIES, DATE1, PREV_CLOSE, OPEN_PRICE, HIGH_PRICE, LOW_PRICE, LAST_PRICE, CLOSE_PRICE, "
    "AVG_PRICE, TTL_TRD_QNTY, TURNOVER_LACS, NO_OF_TRADES, DELIV_QTY, DELIV_PER\n"
)


class _Response:
    def __init__(self, content=b"", status_code=200):
        self.content, self.status_code = content, status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def _xlsx(lines, numeric_text=None):
    """An Excel workbook like the one NSE serves for some old days: strings shared, numbers inline,
    blank cells left out. `numeric_text` rewrites a number's text as Excel stores it."""
    import zipfile
    from xml.sax.saxutils import escape

    strings, sheet = [], []
    for r, line in enumerate(lines, 1):
        cells = []
        for c, value in enumerate(line.split(",")):
            ref = f"{chr(65 + c)}{r}"
            value = value if r == 1 else value.strip()
            if value == "":
                continue
            try:
                float(value)
                text = (numeric_text or {}).get(value, value)
                cells.append(f'<c r="{ref}"><v>{text}</v></c>')
            except ValueError:
                strings.append(value)
                cells.append(f'<c r="{ref}" t="s"><v>{len(strings) - 1}</v></c>')
        sheet.append(f'<row r="{r}">{"".join(cells)}</row>')
    ns = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as book:
        book.writestr(
            "xl/sharedStrings.xml",
            f"<sst {ns}>"
            + "".join(f'<si><t xml:space="preserve">{escape(v)}</t></si>' for v in strings)
            + "</sst>",
        )
        book.writestr(
            "xl/worksheets/sheet1.xml", f"<worksheet {ns}><sheetData>{''.join(sheet)}</sheetData></worksheet>"
        )
    return buffer.getvalue()


def test_eod_fetch_reads_a_bhavcopy_nse_serves_as_excel(monkeypatch):
    lines = [
        FULL_BHAV_HEADER.strip(),
        "AAA, EQ, 08-Aug-2022, 1593.2, 1606.25, 1610, 1590, 1590, 1595.45, 1600.48, 14590, 233.51, 2453, 10036, 68.79",
        "BBB, BE, 08-Aug-2022, 50.64, 52.90, 52.95, 48.96, 50.99, 50.96, 50.75, 6830, 3.47, 26, -, -",
        "CCC, EQ, 08-Aug-2022, 10, 10, 10, 10, 10, 10, 10, 2, 0.01, 1, , ",
    ]
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    csv_text = "\n".join(lines[:3]) + "\n" + lines[3].replace(", , ", ", -, -") + "\n"
    monkeypatch.setattr(eod_loader.requests, "get", lambda *a, **k: _Response(csv_text.encode()))
    expected = eod_loader.fetch(dt.date(2022, 8, 8))
    book = _xlsx(lines, {"68.79": "68.790000000000006"})
    monkeypatch.setattr(eod_loader.requests, "get", lambda *a, **k: _Response(book))
    rows = eod_loader.fetch(dt.date(2022, 8, 8))
    assert rows == expected and len(rows) == 3
    assert rows[0][14] == 68.79 and rows[1][13:] == (None, None) and rows[2][13:] == (None, None)
    for broken in (b"PK\x03\x04 not a zip", _xlsx(lines)[:200]):
        monkeypatch.setattr(eod_loader.requests, "get", lambda *a, b=broken, **k: _Response(b))
        with pytest.raises(ValueError):
            eod_loader.fetch(dt.date(2022, 8, 8))
    monkeypatch.setattr(eod_loader, "XLSX_MAX_PART_BYTES", 100)
    monkeypatch.setattr(eod_loader.requests, "get", lambda *a, **k: _Response(book))
    with pytest.raises(ValueError, match="too large"):
        eod_loader.fetch(dt.date(2022, 8, 8))


def test_eod_fetch_reads_the_old_bhavcopy_when_nse_has_no_full_one(monkeypatch):
    day = dt.date(2021, 11, 4)  # Muhurat session; NSE serves the 2021-11-03 full bhavcopy for it
    other_day = _Response(
        (
            FULL_BHAV_HEADER
            + "AAA, EQ, 03-Nov-2021, 58.55, 58.95, 60.10, 58.05, 58.20, 58.40, 58.92, 64095, 37.77, 834, 29898, 46.65\n"
        ).encode()
    )
    old_text = (
        "SYMBOL,SERIES,OPEN,HIGH,LOW,CLOSE,LAST,PREVCLOSE,TOTTRDQTY,TOTTRDVAL,TIMESTAMP,TOTALTRADES,ISIN,\n"
        "AAA,EQ,60,60,58.75,59.75,59.95,58.4,33522,1998734.9,04-NOV-2021,423,INE144J01027,\n"
        "BBB,BE,10,10,9.5,9.8,9.8,10,1000,9800,04-NOV-2021,5,INE000000001,\n"
        "CCC,GB,5000,5000,5000,5000,5000,5000,1,5000,04-NOV-2021,1,IN0000000002,\n"
    )
    old = _fo_zip(old_text, name="cm04NOV2021bhav.csv")
    answers = {eod_loader.BHAV.format(day): other_day}
    monkeypatch.setattr(eod_loader.requests, "get", lambda url, **k: answers.get(url, _Response(b"", 404)))
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    with pytest.raises(ValueError, match="date mismatch"):
        eod_loader.fetch(day)  # neither file of that day
    answers[eod_loader.BHAV_OLD.format(y=2021, m="NOV", d="04NOV2021")] = _Response(old)
    assert eod_loader.fetch(day) == [
        (
            "2021-11-04",
            "AAA",
            "EQ",
            58.4,
            60.0,
            60.0,
            58.75,
            59.95,
            59.75,
            None,
            33522,
            19.99,
            423,
            None,
            None,
        ),
        ("2021-11-04", "BBB", "BE", 10.0, 10.0, 10.0, 9.5, 9.8, 9.8, None, 1000, 0.1, 5, None, None),
    ]
    assert eod_loader.fetch(day, probe=True) == []  # a weekend or holiday is decided by the full file only
    del answers[eod_loader.BHAV.format(day)]
    assert len(eod_loader.fetch(day)) == 2  # full file missing (404): the old one too
    answers[eod_loader.BHAV_OLD.format(y=2021, m="NOV", d="04NOV2021")] = _Response(
        _fo_zip(old_text.replace("04-NOV", "03-NOV"))
    )
    with pytest.raises(ValueError, match="date mismatch"):
        eod_loader.fetch(day)
    answers[eod_loader.BHAV_OLD.format(y=2021, m="NOV", d="04NOV2021")] = _Response(
        _fo_zip("SYMBOL,SERIES\nAAA,EQ\n")
    )
    with pytest.raises(ValueError, match="unexpected old NSE bhavcopy columns"):
        eod_loader.fetch(day)


def test_eod_fetch_stores_an_average_price_of_zero_as_missing(monkeypatch):
    # GTLINFRA on 2020-07-13: NSE published AVG_PRICE 0.00.
    body = (
        FULL_BHAV_HEADER
        + "GTLINFRA, EQ, 13-Jul-2020, 0.95, 0.90, 0.90, 0.90, 0.90, 0.90, 0.00, 6161122183, 14.16, 909, 1571668, 99.87\n"
    )
    monkeypatch.setattr(eod_loader.requests, "get", lambda *a, **k: _Response(body.encode()))
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    (row,) = eod_loader.fetch(dt.date(2020, 7, 13))
    assert row[9] is None and row[3:9] == (0.95, 0.9, 0.9, 0.9, 0.9, 0.9) and row[10] == 6161122183
    monkeypatch.setattr(
        eod_loader.requests, "get", lambda *a, **k: _Response(body.replace("0.00,", "-0.01,").encode())
    )
    with pytest.raises(ValueError, match="invalid avg_price"):
        eod_loader.fetch(dt.date(2020, 7, 13))


def test_eod_fetch_keeps_every_column_of_eq_and_be_rows(monkeypatch):
    body = {
        "text": FULL_BHAV_HEADER
        + "AAA, EQ, 24-Dec-2026, 169.98, 169.98, 170.50, 165.68, 167.30, 167.17, 167.79, 24684, 41.42, 1121, 17561, 71.14\n"
        + "BBB, BE, 24-Dec-2026, 50.64, 52.90, 52.95, 48.96, 50.99, 50.96, 50.75, 6830, 3.47, 26, -, -\n"
        + "CCC, SM, 24-Dec-2026, 10, 10, 10, 10, 10, 10, 10, 100, 0.01, 1, 100, 100\n"
    }
    monkeypatch.setattr(eod_loader.requests, "get", lambda *a, **k: _Response(body["text"].encode()))
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    rows = eod_loader.fetch(dt.date(2026, 12, 24))
    assert rows == [
        (
            "2026-12-24",
            "AAA",
            "EQ",
            169.98,
            169.98,
            170.5,
            165.68,
            167.3,
            167.17,
            167.79,
            24684,
            41.42,
            1121,
            17561,
            71.14,
        ),
        (
            "2026-12-24",
            "BBB",
            "BE",
            50.64,
            52.9,
            52.95,
            48.96,
            50.99,
            50.96,
            50.75,
            6830,
            3.47,
            26,
            None,
            None,
        ),
    ]  # SM and other series are not stored; BE delivery is blank in NSE's file
    body["text"] = body["text"].replace("167.79, 24684", "190.00, 24684")
    with pytest.raises(ValueError, match="average price"):
        eod_loader.fetch(dt.date(2026, 12, 24))
    body["text"] = FULL_BHAV_HEADER + "AAA, EQ, 24-Dec-2026, 1, 1, 1, 1, 1, 1, 1, 10, -3, 1, 5, 50\n"
    with pytest.raises(ValueError, match="turnover"):
        eod_loader.fetch(dt.date(2026, 12, 24))


def _fo_zip(text, name="fo.csv"):
    buffer = io.BytesIO()
    import zipfile

    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, text)
    return buffer.getvalue()


UDIFF_HEADER = "TradDt,BizDt,FinInstrmTp,TckrSymb,XpryDt,ClsPric,UndrlygPric,OpnIntrst,ChngInOpnIntrst\n"


def test_eod_fo_bhavcopy_gives_one_row_per_future_from_either_format(monkeypatch):
    day = dt.date(2026, 12, 24)
    udiff = _fo_zip(
        UDIFF_HEADER
        + "2026-12-24,2026-12-24,STF,TCS,2026-12-29,1000,990,300,10\n"
        + "2026-12-24,2026-12-24,STF,TCS,2027-01-26,1010,990,100,-5\n"
        + "2026-12-24,2026-12-24,IDF,NIFTY,2026-12-29,24000,23900,900,0\n"
        + "2026-12-24,2026-12-24,STO,TCS,2026-12-29,10,990,5,0\n"
    )
    old = _fo_zip(
        "INSTRUMENT,SYMBOL,EXPIRY_DT,STRIKE_PR,OPTION_TYP,CLOSE,OPEN_INT,CHG_IN_OI,TIMESTAMP\n"
        "FUTSTK,TCS,25-Jan-2023,0,XX,3300,500,20,02-JAN-2023\n"
        "OPTSTK,TCS,25-Jan-2023,3300,CE,50,10,1,02-JAN-2023\n"
    )
    answers = {}
    monkeypatch.setattr(eod_loader.requests, "get", lambda url, **k: answers.get(url, _Response(b"", 404)))
    answers[eod_loader.FO_UDIFF.format(day)] = _Response(udiff)
    legs = REAL_FETCH_FO(day)
    rows = {(r[1], r[2]): r for r in eod_loader.fo_rows(day, legs)}
    assert rows[("TCS", "STF")] == (
        "2026-12-24",
        "TCS",
        "STF",
        "2026-12-29",
        5,
        1000.0,
        990.0,
        1.0101,
        300,
        10,
        400,
        5,
        2,
        25.0,
    )
    assert rows[("NIFTY", "IDF")][3:6] == ("2026-12-29", 5, 24000.0) and len(rows) == 2  # options left out
    with pytest.raises(ValueError, match="partial NSE F&O"):
        monkeypatch.setattr(eod_loader, "MIN_FO_STOCKS", 2)
        REAL_FETCH_FO(day)
    monkeypatch.setattr(eod_loader, "MIN_FO_STOCKS", 1)
    assert REAL_FETCH_FO(dt.date(2026, 12, 26), probe=True) == []  # no file at all
    answers[eod_loader.FO_UDIFF.format(dt.date(2026, 12, 26))] = _Response(udiff)  # Thursday's file again
    assert REAL_FETCH_FO(dt.date(2026, 12, 26), probe=True) == []
    with pytest.raises(ValueError, match="date mismatch"):
        REAL_FETCH_FO(dt.date(2026, 12, 26))
    old_day = dt.date(2023, 1, 2)
    answers[eod_loader.FO_OLD.format(y=2023, m="JAN", d="02JAN2023")] = _Response(old)  # UDiFF answers 404
    (row,) = eod_loader.fo_rows(old_day, REAL_FETCH_FO(old_day))
    assert (
        row[1:7] == ("TCS", "STF", "2023-01-25", 23, 3300.0, None) and row[7] is None
    )  # no underlying price


def test_eod_fo_uses_the_market_activity_report_when_nse_has_no_bhavcopy(monkeypatch):
    day = dt.date(2021, 3, 30)
    report = _fo_zip(
        "INSTRUMENT,SYMBOL    ,EXP_DATE  ,OPEN_PRICE ,HI_PRICE   ,LO_PRICE   ,CLOSE_PRICE,OPEN_INT*      ,TRD_VAL\n"
        "FUTIDX    ,NIFTY     ,29/04/2021,00014700.00,00014900.00,00014650.00,00014845.10,000000011812500,1.00\n"
        "FUTSTK    ,ACC       ,29/04/2021,00001900.00,00001930.00,00001890.00,00001915.65,000000003210000,1.00\n"
        "FUTSTK    ,ACC       ,27/05/2021,00001910.00,00001935.00,00001900.00,00001925.00,000000000028500,1.00\n"
        "FUTIVX    ,INDIAVIX  ,06/04/2021,00000020.00,00000021.00,00000019.00,00000020.50,000000000000000,1.00\n"
        "* - OPEN_INT as available in the trading system at the end of trading hours.\n",
        name="fo30032021.csv",
    )
    answers = {}
    monkeypatch.setattr(eod_loader.requests, "get", lambda url, **k: answers.get(url, _Response(b"", 404)))
    assert REAL_FETCH_FO(day) == []  # no bhavcopy and no report: missing
    answers[eod_loader.FO_ACTIVITY.format(day)] = _Response(report)
    legs = REAL_FETCH_FO(day)
    rows = {(r[1], r[2]): r for r in eod_loader.fo_rows(day, legs)}
    assert set(rows) == {("ACC", "STF"), ("NIFTY", "IDF")}  # volatility futures and the footnote left out
    assert rows[("ACC", "STF")][3:] == (
        "2021-04-29",
        30,
        1915.65,
        None,
        None,
        3210000,
        None,
        3238500,
        None,
        2,
        0.88,
    )
    assert REAL_FETCH_FO(day, probe=True) == []  # the report has no date, so it never finds a weekend session
    monkeypatch.setattr(eod_loader, "MIN_FO_STOCKS", 2)
    with pytest.raises(ValueError, match="partial NSE F&O market activity"):
        REAL_FETCH_FO(day)
    monkeypatch.setattr(eod_loader, "MIN_FO_STOCKS", 1)
    answers[eod_loader.FO_ACTIVITY.format(day)] = _Response(_fo_zip("x", name="fo29032021.csv"))
    with pytest.raises(ValueError, match="has no fo30032021.csv"):
        REAL_FETCH_FO(day)
    answers[eod_loader.FO_OLD.format(y=2021, m="MAR", d="30MAR2021")] = _Response(b"", 500)
    with pytest.raises(RuntimeError, match="HTTP 500"):  # a server error is never read as "no file"
        REAL_FETCH_FO(day)


def test_eod_corporate_action_subject_is_stored_as_nse_wrote_it():
    (row,) = eod_loader.corporate_action_rows(
        [
            {
                "symbol": "abb",
                "exDate": "25-Aug-2023",
                "series": "EQ",
                "subject": " Special Dividend - Rs  5.50 Per Share ",
            }
        ]
    )
    assert row[:5] == ("2023-08-25", "ABB", "Special Dividend - Rs  5.50 Per Share", "EQ", "special_dividend")
    assert row[9] == 5.5


def test_eod_corporate_action_subjects_are_classified():
    cases = {
        "Bonus 1:1": ("bonus", 1, 1, None, None, None),
        "Bonus 3:1": ("bonus", 3, 1, None, None, None),
        "Face Value Split (Sub-Division) - From Rs 10/- Per Share To Rs 2/- Per Share": (
            "split",
            None,
            None,
            10.0,
            2.0,
            None,
        ),
        "Consolidation Of Shares From Rs 1 Per Share To Rs 10 Per Share": (
            "consolidation",
            None,
            None,
            1.0,
            10.0,
            None,
        ),
        "Dividend - Rs 18 Per Share": ("dividend", None, None, None, None, 18.0),
        "Special Dividend - Rs 1.50 Per Share/ Interim Dividend - Rs 1.50 Per Share": (
            "special_dividend",
            None,
            None,
            None,
            None,
            3.0,
        ),
        "Distribution - Rs 3.55 Per Unit Consists Of Interest Rs 2.38 Per Unit": (
            "distribution",
            None,
            None,
            None,
            None,
            3.55,
        ),
        "Rights 1:5 @ Premium Rs 90/-": ("rights", None, None, None, None, None),
        "Demerger": ("demerger", None, None, None, None, None),
        "Buy Back Of Shares": ("buyback", None, None, None, None, None),
        "Annual General Meeting": ("meeting", None, None, None, None, None),
        "Interest Payment": ("other", None, None, None, None, None),
    }
    for subject, expected in cases.items():
        info = eod_loader.classify_action(subject)
        got = (
            info["kind"],
            info["ratio_new"],
            info["ratio_old"],
            info["face_from"],
            info["face_to"],
            info["amount"],
        )
        assert got == expected, subject


def test_eod_corporate_actions_cover_every_stored_month_and_refresh_recent_ones(tmp_path, monkeypatch):
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    conn = eod_loader.connect()
    conn.execute("INSERT INTO eod_sessions VALUES('2026-09-15',1,1,1,1)")
    conn.commit()
    asked = []

    def fetch(first, last):
        asked.append(first.strftime("%Y-%m"))
        if first.month == 11:
            return [
                {
                    "symbol": "TECHM",
                    "series": "EQ",
                    "subject": "Bonus 1:1",
                    "exDate": "30-Nov-2026",
                    "recDate": "30-Nov-2026",
                    "comp": "Tech Mahindra Limited",
                    "isin": "INE669C01036",
                },
                {"symbol": "X", "subject": "Annual General Meeting", "exDate": "-"},
            ]
        return []

    monkeypatch.setattr(eod_loader, "fetch_corporate_actions", fetch)
    assert eod_loader.sync_corporate_actions(conn, dt.date(2026, 12, 28)) == 1
    assert asked == ["2026-09", "2026-10", "2026-11", "2026-12", "2027-01"]
    row = conn.execute("SELECT * FROM corp_actions").fetchone()
    assert (row["symbol"], row["kind"], row["ratio_new"], row["record_date"]) == (
        "TECHM",
        "bonus",
        1,
        "2026-11-30",
    )
    asked.clear()
    eod_loader.sync_corporate_actions(conn, dt.date(2026, 12, 28))
    assert asked == ["2026-11", "2026-12", "2027-01"]  # older months are read once
    conn.close()


def test_eod_sync_stores_futures_for_every_session_and_fails_on_a_missing_fo_file(tmp_path, monkeypatch):
    _fixed_eod_clock(monkeypatch, dt.datetime(2026, 12, 24, 21, 0))
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "DATA", tmp_path)
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        eod_loader, "fetch", lambda day, minimum_rows=None, probe=False: [] if probe else [_cash_row(day)]
    )
    assert eod_loader.sync(2) == 2
    conn = sqlite3.connect(tmp_path / "eod.db")
    assert [r[0] for r in conn.execute("SELECT trade_date FROM fo_sessions ORDER BY 1")] == [
        "2026-12-23",
        "2026-12-24",
    ]
    assert conn.execute("SELECT COUNT(*) FROM corp_action_months").fetchone()[0] > 0
    conn.close()
    _fixed_eod_clock(monkeypatch, dt.datetime(2026, 12, 28, 21, 0))
    monkeypatch.setattr(eod_loader, "fetch_fo", lambda day, probe=False: [])
    with pytest.raises(RuntimeError, match="2026-12-28 F&O bhavcopy missing"):
        eod_loader.sync(2)
    _fixed_eod_clock(monkeypatch, dt.datetime(2026, 12, 29, 19, 0))  # before the deadline: pending only
    monkeypatch.setattr(
        eod_loader, "fetch_fo", lambda day, probe=False: [] if day == dt.date(2026, 12, 29) else _fo_legs(day)
    )
    assert eod_loader.sync(2) == 2

    def offline(first, last):
        raise OSError("NSE unreachable")

    monkeypatch.setattr(eod_loader, "fetch_corporate_actions", offline)
    with pytest.raises(RuntimeError, match="corporate actions"):
        eod_loader.sync(2)


def test_eod_sync_fails_closed_on_unlisted_weekday_404(tmp_path, monkeypatch):
    real_datetime = dt.datetime

    class FixedDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 24, 19, 0, 0)
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(eod_loader.dt, "datetime", FixedDateTime)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "DATA", tmp_path)
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader, "holidays", lambda: set())
    monkeypatch.setattr(eod_loader, "fetch", lambda day, minimum_rows=None, probe=False: [])
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="EOD verification failed"):
        eod_loader.sync(1)


@pytest.mark.parametrize("hour, fails", [(10, False), (18, False), (20, True)])
def test_eod_today_missing_is_a_failure_only_after_the_deadline(tmp_path, monkeypatch, hour, fails):
    real_datetime = dt.datetime

    class FixedDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 24, hour, 30, 0)  # 10:30 is a catch-up run after a reboot
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(eod_loader.dt, "datetime", FixedDateTime)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader, "holidays", lambda: set())
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)

    def fetch(day, minimum_rows=None, probe=False):
        if day == dt.date(2026, 12, 24):
            return []  # NSE has not published today's file
        return [_cash_row(day)]

    monkeypatch.setattr(eod_loader, "fetch", fetch)
    if fails:
        with pytest.raises(RuntimeError, match="2026-12-24 bhavcopy missing"):
            eod_loader.sync(1)
    else:
        assert eod_loader.sync(1) == 1


def test_eod_deadline_is_compared_as_a_time_and_bad_settings_are_named(tmp_path, monkeypatch):
    real_datetime = dt.datetime

    class FixedDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 24, 18, 45, 0)
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(eod_loader.dt, "datetime", FixedDateTime)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader, "holidays", lambda: set())
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        eod_loader,
        "fetch",
        lambda day, minimum_rows=None, probe=False: (
            [] if day == dt.date(2026, 12, 24) else [_cash_row(day)]
        ),
    )
    monkeypatch.setattr(eod_loader, "TODAY_DEADLINE", "8:00")  # 18:45 is after 08:00, not before
    with pytest.raises(RuntimeError, match="2026-12-24 bhavcopy missing"):
        eod_loader.sync(1)
    monkeypatch.setattr(eod_loader, "TODAY_DEADLINE", "eight")
    with pytest.raises(RuntimeError, match="EOD_TODAY_DEADLINE must be HH:MM"):
        eod_loader.sync(1)
    monkeypatch.setattr(eod_loader, "TODAY_DEADLINE", "20:00")
    monkeypatch.setenv("EOD_RETRY_SEC", "nan")
    with pytest.raises(RuntimeError, match="EOD_RETRY_SEC"):
        eod_loader.sync(1)


def test_eod_text_retry_setting_is_a_named_error(tmp_path, monkeypatch):
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setenv("EOD_RETRY_SEC", "abc")
    with pytest.raises(RuntimeError, match="EOD_RETRY_SEC must be 0 or more seconds; got 'abc'"):
        eod_loader.sync(1)


def test_eod_newest_session_is_compared_with_the_latest_earlier_one(tmp_path, monkeypatch):
    real_datetime = dt.datetime

    class FixedDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            value = real_datetime(2026, 12, 24, 19, 0, 0)
            return value.replace(tzinfo=tz) if tz else value

    monkeypatch.setattr(eod_loader.dt, "datetime", FixedDateTime)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "holidays", lambda: set())
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    conn = eod_loader.connect()
    conn.execute(
        "INSERT INTO eod_sessions(trade_date,row_count,eq_rows,downloaded_ts,complete) VALUES('2026-12-23',2000,2000,1,1)"
    )
    conn.commit()
    conn.close()
    seen = []
    monkeypatch.setattr(
        eod_loader,
        "fetch",
        lambda day, minimum_rows=None, probe=False: seen.append((day, minimum_rows)) or [],
    )
    with pytest.raises(RuntimeError):
        eod_loader.sync(1)
    assert seen[0] == (dt.date(2026, 12, 24), (1800, 1800))  # 90% of the earlier session


def test_eod_backfill_passes_a_real_jump_in_listings(tmp_path, monkeypatch):
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    conn = eod_loader.connect()
    conn.execute("INSERT INTO eod_sessions VALUES('2026-08-17',2700,2624,1,1)")
    conn.commit()
    # 14 Aug 2026 had 2463 EQ rows, the next session 2624: a real listing change, not a truncated file.
    assert eod_loader._adjacent_minimum(conn, "2026-08-14") == (int(2624 * 0.9), int(2700 * 0.9))
    assert eod_loader._adjacent_minimum(conn, "2026-08-18") == (int(2624 * 0.9), int(2700 * 0.9))  # newest
    conn.close()
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "fresh.db")
    conn = eod_loader.connect()
    assert eod_loader._adjacent_minimum(conn, "2026-08-14") is None  # nothing to compare with
    conn.close()

    def bhav(eq, be):
        rows = [
            f"E{n:04}, EQ, 18-Aug-2020, 10, 10, 10, 10, 10, 10, 10, 5, 0.01, 1, 5, 100" for n in range(eq)
        ]
        rows += [f"B{n:04}, BE, 18-Aug-2020, 10, 10, 10, 10, 10, 10, 10, 5, 0.01, 1, -, -" for n in range(be)]
        return _Response((FULL_BHAV_HEADER + "\n".join(rows) + "\n").encode())

    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    day = dt.date(2020, 8, 18)
    # NSE's real overnight changes: 2020-08-17 -> 18 moved BE rows to EQ (1387+277 -> 1570+83), and
    # 2022-03-07 listed no BE rows (1653+0 against 1651+210 the next day). Each keeps one count.
    for (eq, be), later in (((1387, 277), (1570, 1653)), ((1653, 0), (1651, 1861))):
        monkeypatch.setattr(eod_loader.requests, "get", lambda *a, eq=eq, be=be, **k: bhav(eq, be))
        minimum = (int(later[0] * 0.9), int(later[1] * 0.9))
        assert len(eod_loader.fetch(day, minimum)) == eq + be
    # A truncated file is short in both.
    monkeypatch.setattr(eod_loader.requests, "get", lambda *a, **k: bhav(1200, 60))
    with pytest.raises(ValueError, match="partial NSE bhavcopy .* 1200 EQ and 1260 EQ\\+BE rows"):
        eod_loader.fetch(day, (1413, 1488))


def test_eod_database_uses_rollback_journal(tmp_path, monkeypatch):
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    conn = eod_loader.connect()
    assert conn.execute("pragma journal_mode").fetchone()[0] == "delete"
    conn.close()
    assert sorted(x.name for x in tmp_path.iterdir()) == ["eod.db"]


def test_eod_holidays_accept_inline_comments(tmp_path, monkeypatch):
    monkeypatch.setattr(eod_loader, "DATA", tmp_path)
    (tmp_path / "nse_holidays.txt").write_text("# list\n2026-10-02  # Gandhi Jayanti\n\n")
    assert eod_loader.holidays() == {"2026-10-02"}


def test_listed_holiday_detection(tmp_path):
    (tmp_path / "nse_holidays.txt").write_text("# header\n2026-10-02  # Gandhi Jayanti\n")
    assert is_listed_holiday(tmp_path, dt.date(2026, 10, 2))
    assert not is_listed_holiday(tmp_path, dt.date(2026, 10, 5))
    assert not is_listed_holiday(tmp_path / "missing", dt.date(2026, 10, 2))


def _holiday_master(*days):
    return {"CM": [{"tradingDate": d, "description": f"Holiday {n}"} for n, d in enumerate(days)]}


def test_calendar_special_sessions_win_over_weekends_and_holidays(tmp_path):
    import nse_calendar

    (tmp_path / "nse_holidays.txt").write_text("2026-11-09  # Diwali\n2026-02-01  # budget Sunday, also listed\n")
    (tmp_path / "nse_special_sessions.txt").write_bytes(b"\xef\xbb\xbf# budget\n2026-02-01  # Union Budget\n")
    assert nse_calendar.is_trading_day(tmp_path, dt.date(2026, 2, 1))  # Sunday, but a listed session
    assert not nse_calendar.is_trading_day(tmp_path, dt.date(2026, 2, 7))  # ordinary Saturday
    assert not nse_calendar.is_trading_day(tmp_path, dt.date(2026, 11, 9))  # weekday holiday
    assert nse_calendar.is_trading_day(tmp_path, dt.date(2026, 11, 10))
    assert nse_calendar.is_trading_day(tmp_path / "missing", dt.date(2026, 11, 9))  # no files: weekdays


def test_calendar_refresh_adds_nse_holidays_and_keeps_hand_written_lines(tmp_path, monkeypatch):
    import nse_calendar

    path = tmp_path / "nse_holidays.txt"
    path.write_text("# mine\n2026-01-26  # Republic Day, typed by hand")  # no final newline
    days = ["26-Jan-2026", "03-Mar-2026", "31-Mar-2026", "03-Apr-2026", "14-Apr-2026", "01-May-2026"]
    monkeypatch.setattr(nse_calendar, "current_year", lambda: 2026)
    asked = []

    def answer(year):
        asked.append(year)
        return _holiday_master(*days)

    added = nse_calendar.refresh_holidays(tmp_path, download=answer)
    assert asked == [2026]  # this year only
    assert added == ["2026-03-03", "2026-03-31", "2026-04-03", "2026-04-14", "2026-05-01"]
    text = path.read_text()
    assert text.startswith("# mine\n2026-01-26  # Republic Day, typed by hand\n")
    assert "2026-03-03  # Holiday 1 (NSE holiday list)\n" in text
    assert nse_calendar.refresh_holidays(tmp_path, download=answer) == []  # nothing new
    assert path.read_text() == text
    for bad in ({"CM": []}, {"FO": []}, [], _holiday_master("2026-03-03", *days[1:]), {"CM": ["x"] * 6}):
        with pytest.raises(ValueError):
            nse_calendar.refresh_holidays(tmp_path, download=lambda year: bad)
        assert path.read_text() == text  # a broken answer never touches the file

    def offline(year):
        raise OSError("no network")

    monkeypatch.setattr(nse_calendar, "download_holiday_master", offline)
    monkeypatch.setenv("HOLIDAY_DIR", str(tmp_path))
    assert nse_calendar.main(["refresh"]) == 1 and path.read_text() == text
    assert nse_calendar.main(["refresh", "x"]) == 2
    fresh = tmp_path / "new"
    assert nse_calendar.refresh_holidays(fresh, download=answer)[0] == "2026-01-26"
    assert (fresh / "nse_holidays.txt").read_text().startswith("# Official NSE holidays")


def test_calendar_refresh_reads_every_year_from_the_first_and_checks_each_answer(tmp_path, monkeypatch):
    import nse_calendar

    per_year = {
        2024: ["26-Jan-2024", "08-Mar-2024", "25-Mar-2024", "29-Mar-2024", "11-Apr-2024"],
        2025: ["26-Feb-2025", "14-Mar-2025", "31-Mar-2025", "10-Apr-2025", "14-Apr-2025"],
        2026: ["26-Jan-2026", "03-Mar-2026", "31-Mar-2026", "03-Apr-2026", "14-Apr-2026"],
    }
    monkeypatch.setattr(nse_calendar, "current_year", lambda: 2026)
    asked = []

    def answer(year):
        asked.append(year)
        return _holiday_master(*per_year[year])

    added = nse_calendar.refresh_holidays(tmp_path, 2024, download=answer)
    assert asked == [2024, 2025, 2026] and len(added) == 15 and added[0] == "2024-01-26"
    assert nse_calendar.is_listed_holiday(tmp_path, dt.date(2025, 3, 14))
    text = (tmp_path / "nse_holidays.txt").read_text()
    # NSE answering another year's list (a year parameter it ignores) adds nothing at all.
    per_year[2023] = per_year[2026]
    with pytest.raises(ValueError, match="2026-01-26 for the holidays of 2023"):
        nse_calendar.refresh_holidays(tmp_path, 2023, download=answer)
    assert (tmp_path / "nse_holidays.txt").read_text() == text
    seen = []
    monkeypatch.setattr(nse_calendar, "download_holiday_master", lambda year: seen.append(year) or {"CM": []})
    monkeypatch.setenv("HOLIDAY_DIR", str(tmp_path))
    assert nse_calendar.main(["refresh", "2025"]) == 1 and seen == [2025]


def test_eod_holiday_refresh_covers_every_year_the_backfill_reads(monkeypatch, capsys):
    import eod_loader

    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return dt.datetime(2026, 12, 29, 19, 0, tzinfo=tz)

    asked = []
    monkeypatch.setattr(eod_loader.dt, "datetime", Clock)
    monkeypatch.setattr(
        eod_loader.nse_calendar, "refresh_holidays", lambda d, first: asked.append(first) or []
    )
    eod_loader.refresh_calendar(21)  # 57 days back: still this year
    eod_loader.refresh_calendar(1700)  # 3415 days back: 2017
    assert asked == [2026, 2017]

    def offline(d, first):
        raise OSError("no network")

    monkeypatch.setattr(eod_loader.nse_calendar, "refresh_holidays", offline)
    eod_loader.refresh_calendar(250)  # a failure keeps the current list
    assert "using the current list" in capsys.readouterr().out


def test_recorders_run_on_a_listed_weekend_session_only(tmp_path, monkeypatch):
    import openalgo

    saturday = dt.datetime(2026, 1, 31, 8, 58, tzinfo=recorder_common.IST)
    monkeypatch.setattr(recorder_common, "now", lambda: saturday)
    monkeypatch.setattr(recorder_common.config, "DATA_DIR", str(tmp_path))
    logins = []

    def login():
        logins.append(1)
        raise RuntimeError("stop after the calendar check")

    recorder_common._record("Fake", "FAKE", login, None, None)  # ordinary Saturday: no login
    assert logins == []
    (tmp_path / "nse_special_sessions.txt").write_text("2026-01-31  # special session\n")
    with pytest.raises(RuntimeError, match="calendar check"):
        recorder_common._record("Fake", "FAKE", login, None, None)
    assert logins == [1]

    runs = []
    monkeypatch.setattr(openalgo, "now", lambda: saturday)
    monkeypatch.setattr(openalgo, "BASE", tmp_path.parent)
    monkeypatch.setattr(openalgo, "Recorder", lambda: SimpleNamespace(run=lambda: runs.append(1)))
    (tmp_path.parent / "data").mkdir(exist_ok=True)
    openalgo.main()
    assert runs == []
    (tmp_path.parent / "data" / "nse_special_sessions.txt").write_text("2026-01-31\n")
    openalgo.main()
    assert runs == [1]


def test_telegram_reports_and_watches_a_listed_weekend_session(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    saturday = dt.date(2026, 1, 31)
    assert tn.is_holiday(settings, saturday)
    assert tn.report_day(settings, dt.datetime(2026, 1, 31, 17, 0, tzinfo=tn.IST)) == dt.date(2026, 1, 30)
    (tmp_path / "nse_special_sessions.txt").write_text("2026-01-31\n")
    assert not tn.is_holiday(settings, saturday)
    assert tn.report_day(settings, dt.datetime(2026, 1, 31, 17, 0, tzinfo=tn.IST)) == saturday
    assert tn.report_day(settings, dt.datetime(2026, 2, 1, 10, 0, tzinfo=tn.IST)) == saturday


def _fixed_eod_clock(monkeypatch, moment):
    real_datetime = dt.datetime

    class FixedDateTime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            return moment.replace(tzinfo=tz) if tz else moment

    monkeypatch.setattr(eod_loader.dt, "datetime", FixedDateTime)


def test_eod_finds_a_weekend_session_once_and_never_fails_on_a_closed_day(tmp_path, monkeypatch):
    _fixed_eod_clock(monkeypatch, dt.datetime(2026, 2, 2, 19, 0))  # Monday after the budget Sunday
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "DATA", tmp_path)
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    calls = []

    def fetch(day, minimum_rows=None, probe=False):
        calls.append((day, probe))
        if day == dt.date(2026, 1, 25):
            raise ValueError("network trouble on a probe")
        if probe and day != dt.date(2026, 2, 1):
            return []  # a closed weekend: NSE served another day's file
        return [_cash_row(day)]

    monkeypatch.setattr(eod_loader, "fetch", fetch)
    assert eod_loader.sync(3) == 3
    assert (dt.date(2026, 2, 1), True) in calls and (dt.date(2026, 2, 2), False) in calls
    conn = sqlite3.connect(tmp_path / "eod.db")
    stored = [r[0] for r in conn.execute("SELECT trade_date FROM eod_sessions ORDER BY 1")]
    assert stored == ["2026-01-30", "2026-02-01", "2026-02-02"]  # the Sunday session counts
    assert [r[0] for r in conn.execute("SELECT trade_date FROM eod_non_sessions")] == ["2026-01-31"]
    conn.close()
    calls.clear()
    assert eod_loader.sync(8) == 8  # reaches back past 2026-01-25, whose probe fails
    assert (dt.date(2026, 1, 25), True) in calls  # the error did not fail the run
    assert (dt.date(2026, 1, 31), True) not in calls  # a known closed day is not asked again
    assert (dt.date(2026, 2, 1), True) not in calls  # nor a stored special session
    conn = sqlite3.connect(tmp_path / "eod.db")
    closed = [r[0] for r in conn.execute("SELECT trade_date FROM eod_non_sessions ORDER BY 1")]
    conn.close()
    assert closed == ["2026-01-24", "2026-01-31"]  # 2026-01-25 is asked again next run


def test_eod_probe_today_is_not_remembered_before_the_deadline(tmp_path, monkeypatch):
    _fixed_eod_clock(monkeypatch, dt.datetime(2026, 2, 7, 18, 45))  # a Saturday, before 20:00
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader, "DATA", tmp_path)
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    monkeypatch.setattr(eod_loader.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        eod_loader,
        "fetch",
        lambda day, minimum_rows=None, probe=False: ([] if probe else [_cash_row(day)]),
    )
    eod_loader.sync(1)
    conn = sqlite3.connect(tmp_path / "eod.db")
    assert [r[0] for r in conn.execute("SELECT trade_date FROM eod_non_sessions")] == []
    conn.close()


def test_eod_probe_reads_another_days_file_as_no_session(monkeypatch):
    header = "SYMBOL,SERIES,DATE1,OPEN_PRICE,HIGH_PRICE,LOW_PRICE,CLOSE_PRICE,TTL_TRD_QNTY,DELIV_QTY,DELIV_PER,PREV_CLOSE,LAST_PRICE,AVG_PRICE,TURNOVER_LACS,NO_OF_TRADES\n"
    body = {"date": "30-Jan-2026"}

    class Response:
        status_code = 200

        @property
        def content(self):
            return (header + f"AAA,EQ,{body['date']},10,11,9,10.5,1000,500,50\n").encode()

        def raise_for_status(self):
            return None

    monkeypatch.setattr(eod_loader.requests, "get", lambda *args, **kwargs: Response())
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 5)  # the short file must not matter for a probe
    saturday = dt.date(2026, 1, 31)
    assert eod_loader.fetch(saturday, probe=True) == []
    with pytest.raises(ValueError):
        eod_loader.fetch(saturday)  # on a trading day the same file is an error
    body["date"] = "31-Jan-2026"
    with pytest.raises(ValueError, match="partial"):
        eod_loader.fetch(saturday, probe=True)  # a real session file is still checked in full
    monkeypatch.setattr(eod_loader, "MIN_EQ_ROWS", 1)
    assert eod_loader.fetch(saturday, probe=True)[0][0] == "2026-01-31"


def test_install_runs_every_timer_daily_and_creates_the_special_sessions_file():
    install = os.path.join(os.path.dirname(os.path.abspath(__file__)), "install.sh")
    with open(install, encoding="utf-8") as handle:
        script = handle.read()
    assert "Mon..Fri" not in script
    assert script.count("OnCalendar=*-*-*") == 8
    assert '_ "$BASE/data/nse_special_sessions.txt"' in script


# --- Historical Downloader: history_common, Upstox and Angel One (Offline, Mocked HTTP) ---

IST_TZ = dt.timezone(dt.timedelta(hours=5, minutes=30))


def _expiry_ms(day):
    """Return 15:30 IST on the given day in epoch milliseconds, the way Upstox sends expiries."""
    return int(dt.datetime.combine(day, dt.time(15, 30), IST_TZ).timestamp() * 1000)


def _uh_fixture(monkeypatch, tmp_path, fail_keys=(), rate_limited=None, extra=(), broken=None, holidays=()):
    """Patch history_common's HTTP with a fake Upstox; return (history_common, call log).

    The fake serves 160 equities, NIFTY and any extra instruments. fail_keys get HTTP 400;
    rate_limited and broken are {"left": n} counters for HTTP 429 replies and truncated bodies.
    Each candle request answers one candle on the last weekday of the requested range.
    """
    import gzip as _gzip

    hc.STOP.clear()
    monkeypatch.setattr(hc, "sleep", lambda seconds: None)
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)  # pacing has its own test
    monkeypatch.setattr(hc, "start_watchdog", lambda: None)
    monkeypatch.setattr(hc, "read_holiday_file", lambda path=None: set())
    instruments = [
        {
            "instrument_key": f"NSE_EQ|K{i:03d}",
            "segment": "NSE_EQ",
            "instrument_type": "EQ",
            "trading_symbol": f"S{i:03d}",
        }
        for i in range(160)
    ]
    instruments += [
        {"instrument_key": "NSE_INDEX|Nifty 50", "segment": "NSE_INDEX", "trading_symbol": "NIFTY"}
    ]
    instruments += list(extra)
    symbols = "Symbol\n" + "\n".join(f"S{i:03d}" for i in range(160))
    calls = {"n": 0, "urls": []}

    def fake_download(url, attempts=4):
        if url == uh.INSTRUMENTS_URL:
            return _gzip.compress(json.dumps(instruments).encode())
        return symbols.encode()

    def fake_http_get(url, timeout=30.0, headers=None):
        if url == uh.HOLIDAYS_URL:
            return json.dumps({"status": "success", "data": holidays}).encode()
        calls["n"] += 1
        calls["urls"].append(url)
        if rate_limited is not None and rate_limited["left"] > 0:
            rate_limited["left"] -= 1
            raise _urlerr.HTTPError(url, 429, "slow", {"Retry-After": "3"}, io.BytesIO(b""))
        if broken is not None and broken["left"] > 0:
            broken["left"] -= 1
            raise __import__("http.client").client.IncompleteRead(b"partial")
        for key in fail_keys:
            if _urlparse.quote(key, safe="") in url:
                raise _urlerr.HTTPError(url, 400, "bad", {}, io.BytesIO(b'{"err":"Invalid date range"}'))
        if "/intraday/" in url:
            day = dt.datetime.now(IST_TZ).date()
        else:
            day = dt.date.fromisoformat(url.rstrip("/").split("/")[-2])
            while day.weekday() >= 5:
                day -= dt.timedelta(days=1)
        stamp = (
            f"{day.isoformat()}T00:00:00+05:30" if "/days/" in url else f"{day.isoformat()}T15:29:00+05:30"
        )
        return json.dumps(
            {"status": "success", "data": {"candles": [[stamp, 1, 2, 0.5, 1.5, 100, 7]]}}
        ).encode()

    monkeypatch.setattr(hc, "download", fake_download)
    monkeypatch.setattr(hc, "http_get", fake_http_get)
    return hc, calls


def _uh_run(tmp_path, *args):
    return uh.main(["--data-dir", str(tmp_path), "run", "--min-free-gb", "0", *args])


def _uh_db(tmp_path):
    return sqlite3.connect(tmp_path / "upstox" / "upstox_history.db")


def test_history_chunks_are_fixed_windows_without_gaps():
    assert hc.chunk_of(dt.date(2022, 1, 15), ("months", 1)) == (dt.date(2022, 1, 1), dt.date(2022, 1, 31))
    assert hc.chunk_of(dt.date(1995, 6, 1), ("months", 120)) == (dt.date(1990, 1, 1), dt.date(1999, 12, 31))
    assert hc.chunk_of(dt.date(2026, 12, 25), ("months", 120)) == (dt.date(2020, 1, 1), dt.date(2029, 12, 31))
    start, end = hc.chunk_of(dt.date(2024, 5, 17), ("days", 30))
    assert (end - start).days == 29 and start <= dt.date(2024, 5, 17) <= end
    for spec in (("months", 1), ("months", 3), ("days", 30), ("days", 2000)):
        windows = list(hc.chunks_backwards(dt.date(2026, 12, 25), dt.date(2019, 2, 3), spec))
        assert all(a[0] == b[1] + dt.timedelta(days=1) for a, b in zip(windows, windows[1:]))
        assert windows[0][0] <= dt.date(2026, 12, 25) <= windows[0][1] and windows[-1][0] <= dt.date(
            2019, 2, 3
        )


def test_history_calendar_settled_day():
    cal = hc.Calendar({dt.date(2026, 12, 25)})  # Friday holiday
    at = lambda *a: dt.datetime(*a, tzinfo=IST_TZ)
    assert cal.settled(at(2026, 12, 24, 15, 0)) == dt.date(2026, 12, 23)  # before close: previous session
    assert cal.settled(at(2026, 12, 24, 16, 0)) == dt.date(2026, 12, 24)  # after close
    assert cal.settled(at(2026, 12, 27, 10, 0)) == dt.date(2026, 12, 24)  # Sunday after a Friday holiday
    assert cal.settled(at(2026, 12, 29, 19, 0), cap=dt.date(2026, 12, 22)) == dt.date(2026, 12, 22)


def test_history_holiday_file_accepts_bom_and_comments(tmp_path):
    path = tmp_path / "nse_holidays.txt"
    path.write_bytes(b"\xef\xbb\xbf2026-01-26  # Republic Day\nnot a date\n\n2026-03-03\n")
    assert hc.read_holiday_file(path) == {dt.date(2026, 1, 26), dt.date(2026, 3, 3)}


def test_history_reused_token_creates_a_separate_contract(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    old = hc.Instrument("NFO", "OLD", "FUT", "NSE_FO|777", expiry="2026-10-27")
    new = dataclasses.replace(old, symbol="NEW", expiry="2026-12-29")
    assert store.instrument_id(old) != store.instrument_id(new)
    assert store.instrument_id(old) == store.instrument_id(dataclasses.replace(old, symbol="RENAMED"))


def test_history_store_cleans_and_never_duplicates_candles(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "X", "EQ", "NSE_EQ|X"))
    day = dt.date(2026, 3, 2)
    ts = hc.ist_seconds(day) + 9 * 3600 + 15 * 60
    good = (ts, 10, 11, 9, 10.5, 5, 0)
    rows, rejected = store.save(
        iid,
        "1m",
        day,
        day,
        [
            good,
            good,  # the same minute twice: one row
            (ts + 60, 10, 9, 11, 10, 5, 0),  # high below low
            (ts - 86400, 10, 11, 9, 10, 5, 0),  # outside the window
            (None, 10, 11, 9, 10, 5, 0),  # unreadable time
            (ts + 120, 10, 11, 9, 10, -1, 0),  # negative volume
            (ts + 180, 10, 11, 9, 10, True, 0),  # boolean volume
            (ts + 240, float("nan"), 11, 9, 10, 5, 0),
        ],
        complete=True,
    )
    assert (rows, rejected) == (1, 6)
    store.save(iid, "1m", day, day, [(ts, 10, 12, 9, 11, 7, 3)], complete=True)  # a refetch replaces
    assert store.conn.execute("SELECT high, volume, oi FROM candles").fetchall() == [(12.0, 7, 3)]


def test_history_broker_databases_never_mix(tmp_path):
    path = tmp_path / "upstox" / "upstox_history.db"
    hc.Store(path, "upstox").close()
    for readonly in (False, True):
        with pytest.raises(SystemExit, match="belongs to broker 'upstox'"):
            hc.Store(path, "angelone", readonly=readonly)
    assert hc.broker_paths(tmp_path, "angelone")["db"] != hc.broker_paths(tmp_path, "upstox")["db"]


def test_history_gap_detection_reopens_missing_minutes(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "G", "EQ", "NSE_EQ|G"))
    first, second = dt.date(2023, 3, 1), dt.date(2023, 3, 2)
    store.save(
        iid,
        "1d",
        dt.date(2023, 3, 1),
        dt.date(2023, 3, 31),
        [(hc.ist_seconds(d), 1, 1, 1, 1, 10, 0) for d in (first, second)],
        True,
    )
    store.save(
        iid,
        "1m",
        dt.date(2023, 3, 1),
        dt.date(2023, 3, 31),
        [(hc.ist_seconds(first) + 33300, 1, 1, 1, 1, 5, 0)],
        True,
    )
    assert store.reopen_gaps("1m", dt.date(2022, 1, 1)) == 1
    assert store.progress(iid, "1m", dt.date(2023, 3, 1))[1:] == (0, 0)


def test_history_upstox_bad_instrument_is_skipped_and_rerun_is_free(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path, fail_keys=("NSE_EQ|K001",))
    assert _uh_run(tmp_path, "--groups", "equity", "index", "--limit", "3") == 0
    c = _uh_db(tmp_path)
    assert c.execute("select count(*) from instruments").fetchone()[0] == 4
    assert c.execute("select count(*) from errors").fetchone()[0] >= 1
    assert (
        c.execute("select count(distinct instrument_id) from candles where timeframe='1m'").fetchone()[0] == 3
    )
    assert c.execute("select distinct broker from instruments").fetchall() == [("upstox",)]
    first = calls["n"]
    assert _uh_run(tmp_path, "--groups", "equity", "index", "--limit", "3") == 0
    # Only the failed instrument is retried; finished and already-topped-up chunks cost nothing.
    retried = [u for u in calls["urls"][first:] if _urlparse.quote("NSE_EQ|K001", safe="") not in u]
    assert retried == []


def test_history_upstox_retries_rate_limit_and_broken_responses(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path, rate_limited={"left": 2}, broken={"left": 2})
    assert _uh_run(tmp_path, "--groups", "index") == 0
    c = _uh_db(tmp_path)
    assert c.execute("select count(*) from errors").fetchone()[0] == 0
    # one per 10-year request since 1990, and one per month since January 2022
    assert c.execute("select count(*) from candles where timeframe='1d'").fetchone()[0] == 4
    months = (dt.datetime.now(IST_TZ).date().year - 2022) * 12 + dt.datetime.now(IST_TZ).date().month
    assert c.execute("select count(*) from candles where timeframe='1m'").fetchone()[0] == months


def test_history_upstox_stop_request_exits_cleanly_and_keeps_data(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path)
    real = hc.http_get

    def stop_after_some(url, timeout=30.0, headers=None):
        if calls["n"] >= 5:
            hc.STOP.set()
        return real(url, timeout)

    monkeypatch.setattr(hc, "http_get", stop_after_some)
    assert _uh_run(tmp_path, "--groups", "equity", "--limit", "5") == 0
    c = _uh_db(tmp_path)
    assert c.execute("pragma integrity_check").fetchone()[0] == "ok"
    assert 0 < c.execute("select count(*) from progress").fetchone()[0] < 5 * 30
    assert c.execute("select status from downloads").fetchone()[0] == "stopped"


def test_history_upstox_skips_nights_without_a_new_session(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path)
    assert _uh_run(tmp_path, "--groups", "index") == 0
    made = calls["n"]
    assert _uh_run(tmp_path, "--groups", "index") == 0
    assert calls["n"] == made  # not even the instrument list


def test_history_upstox_stops_after_repeated_failures_and_on_low_disk(tmp_path, monkeypatch):
    _, calls = _uh_fixture(monkeypatch, tmp_path, fail_keys=tuple(f"NSE_EQ|K{i:03d}" for i in range(160)))
    assert _uh_run(tmp_path, "--groups", "equity") == hc.EXIT_FAILING
    made = calls["n"]
    code = uh.main(["--data-dir", str(tmp_path / "x"), "run", "--groups", "index", "--min-free-gb", "1e9"])
    assert code == hc.EXIT_LOW_DISK
    assert calls["n"] == made  # no network before the disk check


def test_history_upstox_derivatives_nearest_expiry_first_and_final_after_expiry(tmp_path, monkeypatch):
    today = dt.datetime.now(IST_TZ).date()
    past, soon, later = (
        today - dt.timedelta(days=40),
        today + dt.timedelta(days=3),
        today + dt.timedelta(days=60),
    )
    extra = [
        {
            "instrument_key": "NSE_FO|900",
            "segment": "NSE_FO",
            "instrument_type": "CE",
            "trading_symbol": "LATER",
            "underlying_symbol": "NIFTY",
            "expiry": _expiry_ms(later),
            "strike_price": 100,
        },
        {
            "instrument_key": "NSE_FO|901",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "trading_symbol": "SOON",
            "underlying_symbol": "SBIN",
            "expiry": _expiry_ms(soon),
        },
        {
            "instrument_key": "NSE_FO|902",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "trading_symbol": "EXPIRED",
            "underlying_symbol": "TCS",
            "expiry": _expiry_ms(past),
        },
    ]
    _, calls = _uh_fixture(monkeypatch, tmp_path, extra=extra)
    broker = uh.UpstoxHistory()
    master = broker.instrument_master()
    chosen, _ = hc.select_instruments(broker, master, ["idxopt", "futures"], [], [], "NSE", None)
    assert [i.symbol for i in chosen] == ["EXPIRED", "SOON", "LATER"]  # across groups
    assert [i.group for i in chosen] == ["futures", "futures", "idxopt"]
    assert _uh_run(tmp_path, "--groups", "futures") == 0
    c = _uh_db(tmp_path)
    exp_id = c.execute("select id from instruments where symbol='EXPIRED'").fetchone()[0]
    ends = [
        r[0]
        for r in c.execute(
            "select chunk_end from progress where instrument_id=? and timeframe='1m'", (exp_id,)
        )
    ]
    assert max(ends) == past.isoformat()  # never past expiry
    assert c.execute("select min(complete) from progress where instrument_id=?", (exp_id,)).fetchone()[0] == 1
    before = calls["n"]
    hc.STOP.clear()
    c.execute("delete from meta where key like 'synced:%'")
    c.commit()
    assert _uh_run(tmp_path, "--groups", "futures") == 0
    assert not any("/days/" in u for u in calls["urls"][before:])  # derivative daily fetched once


def _walk_ctx(now):
    return {"now": now, "today": now.date(), "final_after": hc.last_close_ts(now), "calendar": hc.Calendar()}


def _downloader(tmp_path, broker, timeframe="1m"):
    hc.STOP.clear()
    store = hc.Store(tmp_path / "h.db", broker.name)
    return hc.Downloader(broker, store, timeframe), store


def test_history_month_end_is_final_only_when_the_data_shows_it(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    broker = uh.UpstoxHistory()
    rows = {"days": [dt.date(2026, 11, 27)]}  # last session missing from the response
    monkeypatch.setattr(
        broker,
        "fetch",
        lambda inst, tf, start, end: [(hc.ist_seconds(d) + 55740, 1, 1, 1, 1, 1, 0) for d in rows["days"]],
    )
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NSE", "M", "EQ", "NSE_EQ|M")
    iid = store.instrument_id(inst)
    ctx = _walk_ctx(dt.datetime(2026, 11, 30, 16, 0, tzinfo=IST_TZ))
    down.walk(inst, iid, "1m", dt.date(2026, 11, 1), ctx)
    assert store.progress(iid, "1m", dt.date(2026, 11, 1))[1] == 0  # not final by the clock alone
    store.conn.execute("update progress set fetched_at=0")
    store.conn.commit()
    rows["days"] = [dt.date(2026, 11, 27), dt.date(2026, 11, 30)]
    down.walk(inst, iid, "1m", dt.date(2026, 11, 1), ctx)
    assert store.progress(iid, "1m", dt.date(2026, 11, 1))[1] == 1  # final once the data shows it


def _expiry_broker(monkeypatch, intraday):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    monkeypatch.setattr(hc, "sleep", lambda s: None)
    broker = uh.UpstoxHistory()
    monkeypatch.setattr(
        broker,
        "fetch",
        lambda inst, tf, start, end: (
            [(hc.ist_seconds(dt.date(2026, 12, 28)) + 55740, 1, 1, 1, 1, 1, 9)]
            if tf == "1m"
            else [(hc.ist_seconds(dt.date(2026, 12, 1)), 1, 1, 1, 1, 1, 1)]
        ),
    )
    monkeypatch.setattr(broker, "fetch_today", intraday)
    return broker


def test_history_expiry_evening_uses_intraday(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)
    monkeypatch.setattr(hc, "now_ist", lambda: dt.datetime(2026, 12, 29, 19, 30, tzinfo=IST_TZ))
    day = hc.ist_seconds(expiry) + 55740
    broker = _expiry_broker(
        monkeypatch, lambda inst, tf: [(day, 2, 2, 2, 2, 5, 9), (day - 60, 2, 2, 2, 2, 5, 9)]
    )
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "X", "CE", "NSE_FO|1", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    down.walk(
        inst, iid, "1m", dt.date(2026, 12, 1), _walk_ctx(dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ))
    )
    assert store.conn.execute("select complete, rows from progress").fetchone() == (1, 3)


def test_history_intraday_failure_keeps_historical_rows(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)
    monkeypatch.setattr(hc, "now_ist", lambda: dt.datetime(2026, 12, 29, 19, 30, tzinfo=IST_TZ))

    def down_intraday(inst, tf):
        raise hc.TemporaryError("intraday down")

    broker = _expiry_broker(monkeypatch, down_intraday)
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "Y", "CE", "NSE_FO|2", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    down.walk(
        inst, iid, "1m", dt.date(2026, 12, 1), _walk_ctx(dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ))
    )
    assert store.conn.execute("select count(*) from candles").fetchone()[0] == 1
    assert store.conn.execute("select complete from progress").fetchone()[0] == 0


def test_history_run_past_midnight_keeps_its_expiry_session(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)  # a Tuesday
    run_start = dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ)
    monkeypatch.setattr(
        hc, "now_ist", lambda: dt.datetime(2026, 12, 30, 0, 30, tzinfo=IST_TZ)
    )  # after midnight
    answer = {"rows": [(hc.ist_seconds(expiry) + 55740, 2, 2, 2, 2, 5, 9)]}
    broker = _expiry_broker(monkeypatch, lambda inst, tf: answer["rows"])
    daily = []
    real_walk = hc.Downloader.walk
    monkeypatch.setattr(
        hc.Downloader,
        "walk",
        lambda self, inst, iid, tf, lower, ctx: (
            daily.append(inst.symbol) if tf == "1d" else None,
            real_walk(self, inst, iid, tf, lower, ctx),
        )[1],
    )
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "Z", "CE", "NSE_FO|7", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    store.save(
        iid,
        "1d",
        dt.date(2026, 12, 1),
        dt.date(2026, 12, 1),
        [(hc.ist_seconds(dt.date(2026, 12, 1)), 1, 1, 1, 1, 1, 1)],
        False,
    )  # seen before
    down.download(inst, iid, _walk_ctx(run_start), None)
    assert daily == ["Z"]  # the expiry-evening daily refresh still runs after midnight
    newest = (
        "SELECT complete FROM progress WHERE instrument_id=? AND timeframe='1m' ORDER BY chunk_start DESC"
    )
    assert store.conn.execute(newest, (iid,)).fetchone()[0] == 1  # intraday candles settle the expiry day
    answer["rows"] = []  # after midnight an empty intraday answer proves nothing
    inst2 = dataclasses.replace(inst, token="NSE_FO|8", symbol="Z2")
    iid2 = store.instrument_id(inst2)
    down.download(inst2, iid2, _walk_ctx(run_start), None)
    assert store.conn.execute(newest, (iid2,)).fetchone()[0] == 0
    stock_option = dataclasses.replace(inst, underlying="SBIN")
    assert broker.refresh_daily(stock_option, True, True) is False  # rate limit: no expiry refresh


def test_history_rate_limiter_caps_and_watchdog_budget(monkeypatch):
    assert hc.MAX_ATTEMPTS * hc.MAX_BACKOFF_SEC < hc.WATCHDOG_SEC  # retries alone can never trip the watchdog
    clock = {"t": 1000.0}
    monkeypatch.setattr(hc.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(hc, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    limiter = hc.RateLimiter(uh.RATE_LIMIT)
    stamps = []
    for _ in range(2500):
        limiter.wait()
        stamps.append(clock["t"])
    for span, cap in ((1.0, 50), (60.0, 500), (1800.0, 2000)):  # the Upstox caps
        assert max(bisect.bisect_left(stamps, s + span) - i for i, s in enumerate(stamps)) <= cap
    assert max(b - a for a, b in zip(stamps, stamps[1:])) < 60  # no long pauses


def test_history_rate_limit_is_per_broker_and_set_from_env(monkeypatch):
    monkeypatch.setenv("ANGELONE_HISTORY_RATE_LIMIT", "1:1,60:30")
    monkeypatch.setenv("UPSTOX_HISTORY_MIN_GAP_SEC", "2.5")
    angel = ah.RATE_LIMIT.with_env("angelone")
    assert angel.windows == ((1.0, 1), (60.0, 30)) and angel.gap() == 2.0
    assert (
        uh.RATE_LIMIT.with_env("upstox").gap() == 2.5
        and uh.RATE_LIMIT.with_env("upstox").windows == uh.RATE_LIMIT.windows
    )
    assert ah.RATE_LIMIT.windows == ((1.0, 2), (60.0, 150), (3600.0, 4500))  # defaults untouched
    monkeypatch.setenv("ANGELONE_HISTORY_RATE_LIMIT", "fast")
    with pytest.raises(SystemExit, match="RATE_LIMIT"):
        ah.RATE_LIMIT.with_env("angelone")


def test_history_single_instance_lock(tmp_path):
    db = tmp_path / "h.db"
    held = hc.acquire_lock(db)
    with pytest.raises(SystemExit) as exc:
        hc.acquire_lock(db)
    assert exc.value.code == hc.EXIT_LOCKED
    held.close()
    hc.acquire_lock(db).close()


def test_history_launcher_finds_broker_modules():
    assert hc.load_broker("upstox") is uh.UpstoxHistory and hc.load_broker("angelone") is ah.AngelOneHistory
    with pytest.raises(SystemExit, match="no broker module"):
        hc.load_broker("nosuchbroker")
    for cls in (uh.UpstoxHistory, ah.AngelOneHistory):
        assert set(cls.chunks) <= set(hc.TIMEFRAMES) and cls.name and cls.rate_limit.windows


def test_history_install_refuses_symlink_ownership_change(tmp_path):
    target = tmp_path / "root-owned"
    target.write_text("x")
    link = tmp_path / "nifty200.csv"
    link.symlink_to(target)
    with pytest.raises(SystemExit, match="refusing"):
        hc.safe_chown(link, 65534, 65534)


def test_history_install_refuses_planted_db_symlink(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.os, "geteuid", lambda: 0)
    monkeypatch.setattr(hc, "SYSTEMD_DIR", tmp_path / "units")
    monkeypatch.setattr(
        hc.subprocess, "run", lambda *a, **k: __import__("subprocess").CompletedProcess(a, 0, "", "")
    )
    victim = tmp_path / "etc"
    victim.mkdir()
    (victim / "shadow").write_text("secret")
    hist = tmp_path / "history"
    (hist / "upstox").mkdir(parents=True)
    (hist / "upstox" / "upstox_history.db").symlink_to(victim / "shadow")
    user = pwd.getpwuid(65534).pw_name
    install = ["install", "--user", user, "--groups", "index", "--python", sys.executable]
    with pytest.raises(SystemExit, match="symlink"):
        uh.main(["--data-dir", str(hist), *install])
    linked = tmp_path / "linked"
    linked.mkdir()
    (linked / "upstox").symlink_to(victim)
    with pytest.raises(SystemExit, match="symlink"):
        uh.main(["--data-dir", str(linked), *install])
    assert victim.stat().st_uid == os.getuid() and (victim / "shadow").stat().st_uid == os.getuid()


def test_history_install_refuses_hardlinked_file(tmp_path):
    victim = tmp_path / "victim"
    victim.write_text("x")
    os.link(victim, tmp_path / "upstox_history.db")
    with pytest.raises(SystemExit, match="hard links"):
        hc.safe_chown(tmp_path / "upstox_history.db", 65534, 65534)


def test_history_install_writes_a_service_for_any_broker(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.os, "geteuid", lambda: 0)
    monkeypatch.setattr(hc, "SYSTEMD_DIR", tmp_path / "units")
    (tmp_path / "units").mkdir()
    ran, owned = [], []
    monkeypatch.setattr(
        hc.subprocess,
        "run",
        lambda cmd, **k: ran.append(cmd) or __import__("subprocess").CompletedProcess(cmd, 0, "", ""),
    )
    monkeypatch.setattr(hc.os, "lchown", lambda path, uid, gid: owned.append(str(path)))
    user = pwd.getpwuid(65534).pw_name
    data = tmp_path / "my data"
    assert (
        ah.main(
            [
                "--data-dir",
                str(data),
                "--env-prefix",
                "SQ4",
                "install",
                "--user",
                user,
                "--groups",
                "equity",
                "--index",
                "NIFTY 200",
                "--python",
                sys.executable,
                "--at",
                "20:30",
                "--start",
            ]
        )
        == 0
    )
    unit = (tmp_path / "units" / "angelone-history.service").read_text()
    assert '--env-prefix SQ4 run --timeframe 1m --exchange NSE --groups equity --index "NIFTY 200"' in unit
    assert f'ReadWritePaths="{data / "angelone"}"' in unit and "RestartPreventExitStatus=2 3 78" in unit
    assert f"WorkingDirectory={data / 'angelone'}\n" in unit  # systemd does not unquote this one
    assert (
        "OnCalendar=*-*-* 20:30:00 Asia/Kolkata"
        in (tmp_path / "units" / "angelone-history.timer").read_text()
    )
    assert ["systemctl", "start", "--no-block", "angelone-history.service"] in ran
    assert owned == [str(data / "angelone")]
    assert hc.systemd_quote("/data/my$dir", command=False) == "/data/my$dir"
    assert hc.systemd_quote("/data/my$dir") == "/data/my$$dir"


def test_history_run_downloads_the_instrument_list_every_time(tmp_path, monkeypatch):
    _uh_fixture(monkeypatch, tmp_path)
    fetched = []
    real = uh.UpstoxHistory.instrument_master
    monkeypatch.setattr(uh.UpstoxHistory, "instrument_master", lambda self: fetched.append(1) or real(self))
    assert _uh_run(tmp_path, "--symbols", "S001", "--timeframe", "1d") == 0
    assert _uh_run(tmp_path, "--symbols", "S002", "--timeframe", "1d") == 0
    assert len(fetched) == 2  # a contract listed today is never missed because of a cached list
    assert (
        uh.main(["--data-dir", str(tmp_path), "search", "S00"]) == 0 and len(fetched) == 2
    )  # search may reuse it


def test_history_settings_come_from_the_repository_env_file(tmp_path, monkeypatch):
    (tmp_path / ".env").write_text("UPSTOX_HISTORY_MIN_GAP_SEC=4\n")
    monkeypatch.setattr(hc, "BASE", tmp_path)
    monkeypatch.delenv("UPSTOX_HISTORY_MIN_GAP_SEC", raising=False)
    with pytest.raises(SystemExit, match="does not exist yet"):
        uh.main(["--data-dir", str(tmp_path), "stats"])
    try:
        assert uh.RATE_LIMIT.with_env("upstox").gap() == 4.0  # read from .env, no shell variable needed
    finally:
        os.environ.pop("UPSTOX_HISTORY_MIN_GAP_SEC", None)


def test_history_stop_or_refusal_before_the_loop_have_their_exit_codes(tmp_path, monkeypatch):
    _uh_fixture(monkeypatch, tmp_path)

    def stopped(self):
        raise hc.StopRequested

    def refused(self):
        raise hc.LoginRefused("Invalid PIN")

    monkeypatch.setattr(uh.UpstoxHistory, "instrument_master", stopped)
    assert _uh_run(tmp_path, "--groups", "index") == 0
    monkeypatch.setattr(uh.UpstoxHistory, "instrument_master", refused)
    assert _uh_run(tmp_path, "--groups", "index") == hc.EXIT_LOGIN_REFUSED


def test_history_one_broken_instrument_does_not_end_the_run_and_crashes_are_recorded(tmp_path, monkeypatch):
    _uh_fixture(monkeypatch, tmp_path)
    real = hc.Downloader.download

    def broken_first(self, inst, iid, ctx, start):
        if inst.symbol == "S000":
            raise ValueError("unexpected")
        return real(self, inst, iid, ctx, start)

    monkeypatch.setattr(hc.Downloader, "download", broken_first)
    assert _uh_run(tmp_path, "--groups", "equity", "--limit", "2", "--timeframe", "1d") == 0
    c = _uh_db(tmp_path)
    assert c.execute("select count(*) from errors where message like 'ValueError%'").fetchone()[0] == 1
    assert c.execute("select count(distinct instrument_id) from candles").fetchone()[0] == 1
    monkeypatch.setattr(hc.Downloader, "download", lambda *a: (_ for _ in ()).throw(KeyboardInterrupt()))
    with pytest.raises(KeyboardInterrupt):
        _uh_run(tmp_path, "--groups", "equity", "--limit", "1", "--timeframe", "1d")
    assert c.execute("select status from downloads order by id desc").fetchone()[0] == "failed"


def test_history_empty_newest_window_does_not_end_the_walk(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    broker = uh.UpstoxHistory()
    asked = []

    def fetch(inst, tf, start, end):
        asked.append(start)
        return [] if start.year == 2030 else [(hc.ist_seconds(end), 1, 1, 1, 1, 1, 0)]

    monkeypatch.setattr(broker, "fetch", fetch)
    down, store = _downloader(tmp_path, broker, "1d")
    inst = hc.Instrument("NSE", "W", "EQ", "NSE_EQ|W")
    iid = store.instrument_id(inst)
    ctx = _walk_ctx(dt.datetime(2030, 1, 2, 16, 0, tzinfo=IST_TZ))  # a 10-year window that just began
    down.walk(inst, iid, "1d", dt.date(1990, 1, 1), ctx)
    assert [d.year for d in asked] == [2030, 2020, 2010, 2000, 1990]


def test_history_daily_runs_follow_the_derivative_refresh_rule(tmp_path, monkeypatch):
    later = dt.datetime.now(IST_TZ).date() + dt.timedelta(days=60)
    extra = [
        {
            "instrument_key": "NSE_FO|950",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "trading_symbol": "FUTX",
            "underlying_symbol": "SBIN",
            "expiry": _expiry_ms(later),
        }
    ]
    _, calls = _uh_fixture(monkeypatch, tmp_path, extra=extra)
    assert _uh_run(tmp_path, "--groups", "futures", "--timeframe", "1d") == 0
    first = calls["n"]
    assert first == 1  # one window: no contract trades five years before its expiry
    c = _uh_db(tmp_path)
    c.execute("delete from meta where key like 'synced:%'")
    c.commit()
    assert _uh_run(tmp_path, "--groups", "futures", "--timeframe", "1d") == 0
    assert calls["n"] == first  # a seen derivative is not asked again before its expiry evening
    broker = ah.AngelOneHistory()
    option = hc.Instrument("NFO", "O", "CE", "1", expiry="2027-01-28", underlying="NIFTY")
    assert broker.earliest_for(option, "1d") > dt.date(2021, 1, 1)


def test_history_session_that_keeps_expiring_stops_the_run(angel_env):
    tmp_path, state = angel_env
    smart = importlib.import_module("SmartApi.smartExceptions")
    state["client"] = _FakeSmartApi(script=[smart.TokenException("Invalid Token")] * 40)
    assert _angel_run(tmp_path, timeframe="1d") == hc.EXIT_FAILING
    assert state["logins"] == hc.MAX_RELOGINS + 1  # the first login and ten re-logins, then the run stops


def test_history_install_needs_a_selection(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.os, "geteuid", lambda: 0)
    with pytest.raises(SystemExit, match="needs what to download"):
        uh.main(["--data-dir", str(tmp_path), "install", "--user", pwd.getpwuid(65534).pw_name])


def _compare_stores(tmp_path):
    a = hc.Store(hc.broker_paths(tmp_path, "angelone")["db"], "angelone")
    b = hc.Store(hc.broker_paths(tmp_path, "upstox")["db"], "upstox")
    base = hc.ist_seconds(dt.date(2026, 12, 1)) + 9 * 3600 + 15 * 60
    rows = [(base + 60 * k, 100.0, 101.0, 99.0, 100.5, 10, 0) for k in range(10)]
    for store, token, index_token, index_name in (
        (a, "11536", "99926033", "NIFTY 200"),
        (b, "NSE_EQ|INE467B01029", "NSE_INDEX|Nifty 200", "Nifty 200"),
    ):
        tcs = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", token))
        index = store.instrument_id(
            hc.Instrument("NSE", index_name.upper(), "INDEX", index_token, index_name)
        )
        fut = store.instrument_id(
            hc.Instrument(
                "NFO", f"TCS FUT {token}", "FUT", token + "F", expiry="2026-12-29", underlying="TCS"
            )
        )
        own = [list(r) for r in rows]
        if store is a:
            own[3][4] = 100.65  # close off by Rs 0.15
            own[5][5] = 20  # volume doubled
            del own[7]  # one minute only at upstox
            own.append([base - 120, 1, 1, 1, 1, 1, 0])  # before upstox's first candle: not judged
        store.save(tcs, "1m", dt.date(2026, 11, 30), dt.date(2026, 12, 1), own, True)
        store.save(index, "1m", dt.date(2026, 12, 1), dt.date(2026, 12, 1), rows, True)
        store.save(fut, "1m", dt.date(2026, 12, 1), dt.date(2026, 12, 1), rows, True)
        store.close()


def test_history_compare_two_brokers_finds_each_kind_of_difference(tmp_path, capsys):
    _compare_stores(tmp_path)
    csv_path = tmp_path / "diff.csv"
    code = hc.launch(
        [
            "compare",
            "angelone",
            "upstox",
            "--data-dir",
            str(tmp_path),
            "--symbols",
            "TCS",
            "INFY",
            "--index",
            "nifty 200",
            "--groups",
            "futures",
            "--csv",
            str(csv_path),
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    lines = {
        line[:20].strip(): line[20:].split() for line in out.splitlines() if line.startswith(("TCS", "NIFTY"))
    }
    assert lines["TCS"][:5] == ["9", "0", "1", "1", "1"]  # both, only A, only B, price, volume
    assert lines["NIFTY 200"][:5] == ["10", "0", "0", "0", "0"]  # index matched by name, not token
    assert lines["TCS FUT 11536"][:5] == ["10", "0", "0", "0", "0"]  # future matched by underlying + expiry
    assert "not in both databases: INFY" in out
    assert "total: 3 instruments, 30 candles judged, 27 identical (90.00%)" in out
    issues = sorted(row.split(",")[2] for row in csv_path.read_text().splitlines()[1:])
    assert issues == ["only_b", "price", "volume"]
    with pytest.raises(SystemExit, match="different brokers"):
        hc.launch(["compare", "upstox", "upstox", "--data-dir", str(tmp_path), "--symbols", "TCS"])
    with pytest.raises(SystemExit, match="download fyers"):
        hc.launch(["compare", "fyers", "upstox", "--data-dir", str(tmp_path), "--symbols", "TCS"])


def test_history_compare_tolerances(tmp_path, capsys):
    _compare_stores(tmp_path)
    assert (
        hc.launch(
            [
                "compare",
                "angelone",
                "upstox",
                "--data-dir",
                str(tmp_path),
                "--symbols",
                "TCS",
                "--price-tolerance",
                "0.2",
                "--volume-tolerance",
                "0.6",
            ]
        )
        == 0
    )
    tcs = next(line[20:].split() for line in capsys.readouterr().out.splitlines() if line.startswith("TCS "))
    assert tcs[3:5] == ["0", "0"]  # within the wider tolerances


def test_history_unreadable_env_file_is_not_fatal(tmp_path, monkeypatch, capsys):
    import telegram_notify

    def unreadable(path):
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(telegram_notify, "load_dotenv_file", unreadable)
    with pytest.raises(SystemExit, match="does not exist yet"):  # got past .env to the command itself
        uh.main(["--data-dir", str(tmp_path), "stats"])
    assert "not read (PermissionError)" in capsys.readouterr().out


def test_history_bad_rate_limit_settings_are_refused(monkeypatch):
    for name, value in (
        ("RATE_LIMIT", "inf:5"),
        ("RATE_LIMIT", "60:0"),
        ("MIN_GAP_SEC", "abc"),
        ("MIN_GAP_SEC", "-5"),
        ("MIN_GAP_SEC", "nan"),
        ("MIN_GAP_SEC", "inf"),
    ):
        monkeypatch.setenv(f"UPSTOX_HISTORY_{name}", value)
        with pytest.raises(SystemExit, match=name):
            uh.RATE_LIMIT.with_env("upstox")
        monkeypatch.delenv(f"UPSTOX_HISTORY_{name}")
    monkeypatch.setenv("UPSTOX_HISTORY_MIN_GAP_SEC", "0")
    assert uh.RATE_LIMIT.with_env("upstox").gap() == 1.0  # 0 keeps the window-derived pace


def test_history_candle_check_refuses_booleans_and_fractional_times():
    start = hc.ist_seconds(dt.date(2026, 3, 2))
    good = (start + 33300, 10, 11, 9, 10.5, 5, 0)
    assert hc.valid_candle(good, start, start + 86400)
    for bad in (
        (start + 33300.5, 10, 11, 9, 10.5, 5, 0),
        (True, 10, 11, 9, 10.5, 5, 0),
        (start + 33300, True, 2, 1, 1.5, 5, 0),
        (start + 33300, 10, 11, 9, 10.5, 5.5, 0),
    ):
        assert hc.valid_candle(bad, start, start + 86400) is None, bad


def test_history_no_sleep_after_the_last_attempt_and_zero_retry_after(tmp_path, monkeypatch):
    sleeps = []
    monkeypatch.setattr(hc, "sleep", sleeps.append)
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    down, store = _downloader(tmp_path, uh.UpstoxHistory())

    def limited():
        raise hc.RateLimited("slow", 0.0)

    with pytest.raises(hc.TemporaryError, match="gave up"):
        down.call(limited)
    assert sleeps == [0.0] * (hc.MAX_ATTEMPTS - 1)  # Retry-After: 0 means now, and none after the last


def test_history_upstox_retry_after_must_be_ascii_digits(monkeypatch):
    def answer(header):
        def fake(url, timeout=30.0, headers=None):
            raise _urlerr.HTTPError(url, 429, "slow", {"Retry-After": header}, io.BytesIO(b""))

        monkeypatch.setattr(hc, "http_get", fake)
        with pytest.raises(hc.RateLimited) as exc:
            uh.get_candles("https://example.invalid/x")
        return exc.value.retry_after

    assert answer("7") == 7.0 and answer("\u00b2") is None and answer("soon") is None


def test_history_expiry_intraday_with_only_invalid_candles_stays_open(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)
    monkeypatch.setattr(
        hc, "now_ist", lambda: dt.datetime(2026, 12, 30, 0, 30, tzinfo=IST_TZ)
    )  # after midnight
    broken = (hc.ist_seconds(expiry) + 55740, 0, 0, 0, 0, 5, 9)  # open 0: not a candle
    broker = _expiry_broker(monkeypatch, lambda inst, tf: [broken])
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "Q", "CE", "NSE_FO|3", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    down.walk(
        inst, iid, "1m", dt.date(2026, 12, 1), _walk_ctx(dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ))
    )
    assert store.conn.execute("select complete from progress").fetchone()[0] == 0


def test_history_sync_marker_ignores_order_and_case_but_not_a_changed_symbols_file(tmp_path):
    def args(**kw):
        base = dict(
            timeframe="1m",
            exchange="NSE",
            groups=["equity", "index"],
            symbols=[],
            index=[],
            symbols_file=None,
            from_date=None,
        )
        return argparse.Namespace(**{**base, **kw})

    assert hc.sync_key(args()) == hc.sync_key(args(exchange="nse", groups=["index", "equity"]))
    assert hc.sync_key(args(symbols=["tcs", "INFY"])) == hc.sync_key(args(symbols=["INFY", "TCS"]))
    listing = tmp_path / "symbols.csv"
    listing.write_text("Symbol\nTCS\n")
    first = hc.sync_key(args(symbols_file=str(listing)))
    listing.write_text("Symbol\nTCS\nINFY\n")
    assert hc.sync_key(args(symbols_file=str(listing))) != first


def test_history_refetch_gaps_starts_at_the_first_intraday_candle(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "MIDCPNIFTY", "INDEX", "NSE_INDEX|Mid"))
    old, launch = dt.date(2022, 1, 3), dt.date(2022, 4, 4)
    store.save(iid, "1d", old, launch, [(hc.ist_seconds(d), 1, 1, 1, 1, 0, 0) for d in (old, launch)], True)
    store.save(iid, "1m", dt.date(2022, 1, 1), dt.date(2022, 1, 31), [], True)
    store.save(iid, "1m", launch, launch, [(hc.ist_seconds(launch) + 33300, 1, 1, 1, 1, 0, 0)], True)
    assert store.reopen_gaps("1m", dt.date(2022, 1, 1)) == 0  # 2022-01-03 is before minute data began


def test_history_export_never_overwrites_a_lookalike_name_and_survives_a_broken_manifest(tmp_path):
    store = hc.Store(tmp_path / "upstox" / "upstox_history.db", "upstox")
    day = dt.date(2026, 3, 2)
    candle = [(hc.ist_seconds(day) + 33300, 1, 2, 0.5, 1.5, 10, 0)]
    for symbol, token in (("NIFTY 50", "a"), ("NIFTY_50", "b")):
        iid = store.instrument_id(hc.Instrument("NSE", symbol, "EQ", token))
        store.save(iid, "1m", day, day, candle, True)
    folder = tmp_path / "out" / "1m"
    folder.mkdir(parents=True)
    (folder / "manifest.json").write_text("{broken")
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 2
    manifest = json.loads((folder / "manifest.json").read_text())
    assert sorted(m["symbol"] for m in manifest.values()) == ["NIFTY 50", "NIFTY_50"] and len(manifest) == 2
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 2  # a rerun keeps the same two names
    assert len(json.loads((folder / "manifest.json").read_text())) == 2


def test_history_unit_values_with_line_breaks_are_refused():
    with pytest.raises(SystemExit, match="line break"):
        hc.systemd_quote("/data/x\nExecStartPre=/bin/sh")


def test_history_angel_invalid_ip_is_permanent_and_prefix_and_numbers_are_cleaned():
    assert isinstance(ah.classify("Access denied: Invalid IP"), hc.PermanentError)
    assert isinstance(ah.classify("Access denied because of exceeding access rate"), hc.RateLimited)
    assert ah.number("nan") is None and ah.number("inf") is None and ah.number("750", int) == 750
    assert ah.AngelOneHistory(argparse.Namespace(env_prefix="  sq4_ ")).prefix == "SQ4"
    assert ah.AngelOneHistory(argparse.Namespace(env_prefix="   ")).prefix == "ANGEL"


def test_history_one_tick_rounding_is_kept_but_broken_bars_are_not():
    start = hc.ist_seconds(dt.date(2024, 6, 25))
    ts = start + 33300
    # ABCAPITAL 2024-06-25 09:15 at Upstox: low 238.52 above the open 238.50, a rounding quirk
    assert hc.valid_candle((ts, 238.5, 239.4, 238.52, 239.0, 1000, 0), start, start + 86400)
    assert hc.valid_candle((ts, 238.5, 239.4, 238.6, 239.0, 1000, 0), start, start + 86400) is None
    assert hc.valid_candle((ts, 10, 9, 11, 10, 5, 0), start, start + 86400) is None  # high far below low
    big = 2**53 + 1
    assert hc.valid_candle((ts, 1, 2, 0.5, 1.5, big, 0), start, start + 86400)[5] == big  # exact count


def test_history_compare_edge_cases(tmp_path, capsys):
    a = hc.Store(hc.broker_paths(tmp_path, "angelone")["db"], "angelone")
    b = hc.Store(hc.broker_paths(tmp_path, "upstox")["db"], "upstox")
    early, late = dt.date(2022, 1, 10), dt.date(2026, 12, 24)
    for store, day, token in ((a, early, "1"), (b, late, "NSE_EQ|1")):
        tcs = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", token))
        store.save(tcs, "1m", day, day, [(hc.ist_seconds(day) + 33300, 1, 1, 1, 1, 5, 0)], True)
        index = store.instrument_id(hc.Instrument("NSE", "NIFTY 50", "INDEX", "i" + token, "Nifty 50"))
        store.save(
            index,
            "1m",
            late,
            late,
            [(hc.ist_seconds(late) + 33300, 1, 1, 1, 1, 5 if store is a else 0, 0)],
            True,
        )
        fut = store.instrument_id(
            hc.Instrument("BFO", "SENSEX FUT", "FUT", "f" + token, expiry="2026-12-29", underlying="SENSEX")
        )
        store.close()
    base = ["compare", "angelone", "upstox", "--data-dir", str(tmp_path)]
    assert hc.launch(base + ["--symbols", "TCS", "--index", "NIFTY 50", "--index", "nifty 50"]) == 0
    out = capsys.readouterr().out
    assert "TCS" in out and "no overlap" in out and "2026-12-24 .. 2022" not in out  # disjoint ranges
    assert sum(line.startswith("NIFTY 50") for line in out.splitlines()) == 1  # one index, two spellings
    assert "b=0" in out  # volume only at one broker
    for bad in (["--price-tolerance", "-1"], ["--volume-tolerance", "nan"]):
        with pytest.raises(SystemExit, match="must be 0 or more"):
            hc.launch(base + ["--symbols", "TCS", *bad])
    with pytest.raises(SystemExit, match="--index NAME"):
        hc.launch(base + ["--groups", "index"])
    assert hc.match_key("FUT", "NFO", "X", "2026-12-29", "SENSEX", None) != hc.match_key(
        "FUT", "BFO", "X", "2026-12-29", "SENSEX", None
    )


def test_history_export_tolerates_a_manifest_entry_that_is_not_an_object(tmp_path):
    store = hc.Store(tmp_path / "upstox" / "upstox_history.db", "upstox")
    day = dt.date(2026, 3, 2)
    iid = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", "a"))
    store.save(iid, "1m", day, day, [(hc.ist_seconds(day) + 33300, 1, 2, 0.5, 1.5, 10, 0)], True)
    folder = tmp_path / "out" / "1m"
    folder.mkdir(parents=True)
    (folder / "manifest.json").write_text(json.dumps({"NSE_TCS.parquet": "junk"}))
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 1
    assert json.loads((folder / "manifest.json").read_text())["NSE_TCS.parquet"]["rows"] == 1


def test_history_missing_symbols_file_is_a_clear_error(tmp_path, monkeypatch):
    _uh_fixture(monkeypatch, tmp_path)
    with pytest.raises(SystemExit, match="symbols-file .* not found"):
        _uh_run(tmp_path, "--groups", "equity", "--symbols-file", str(tmp_path / "none.csv"))


def test_history_rate_limiter_slows_down_after_throttling_and_recovers(tmp_path, monkeypatch, capsys):
    limiter = hc.RateLimiter(ah.RATE_LIMIT)
    assert limiter.gap == 0.8 and limiter.penalty == 0
    for expected in (1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0):
        limiter.slow_down()
        assert limiter.penalty == expected  # doubles, capped at MAX_PENALTY_SEC
    for _ in range(200):
        limiter.speed_up()
    assert limiter.penalty == 0.0  # back to the configured pace after enough good answers
    clock = {"t": 1000.0}
    monkeypatch.setattr(hc.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(hc, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    limiter.slow_down()
    limiter.slow_down()  # 2 s extra
    limiter.wait()
    first = clock["t"]
    limiter.wait()
    assert clock["t"] - first >= 2.8  # 0.8 s pace plus the 2 s learned spacing

    down, store = _downloader(tmp_path, uh.UpstoxHistory())
    answers = iter([hc.RateLimited("slow"), hc.RateLimited("slow"), "ok"])

    def flaky():
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    assert down.call(flaky) == "ok"
    out = capsys.readouterr().out
    assert out.count("[retry] Upstox rate limited") == 2 and "(1/8)" in out and "(2/8)" in out


def test_history_killed_run_is_marked_interrupted_by_the_next_one(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    store.start_download("1m", 1, {})  # killed before finish_download
    store.start_download("1m", 1, {})
    assert [r[0] for r in store.conn.execute("SELECT status FROM downloads ORDER BY id")] == [
        "interrupted",
        "running",
    ]


def test_history_angel_master_leaves_out_exchange_test_contracts(angel_env, monkeypatch):
    scrips = [
        {
            "token": "1",
            "symbol": "11NSETEST-EQ",
            "name": "11NSETEST",
            "instrumenttype": "",
            "exch_seg": "NSE",
        },
        {
            "token": "2",
            "symbol": "011NSETEST27NOV36FUT",
            "name": "011NSETEST",
            "instrumenttype": "FUTSTK",
            "exch_seg": "NFO",
            "expiry": "27NOV2036",
            "lotsize": "50",
        },
        {
            "token": "2885",
            "symbol": "RELIANCE-EQ",
            "name": "RELIANCE",
            "instrumenttype": "",
            "exch_seg": "NSE",
        },
    ]
    monkeypatch.setattr(ah, "_fetch_scrips", lambda: scrips)
    assert [i.symbol for i in ah.AngelOneHistory().instrument_master()] == ["RELIANCE"]


def test_history_tick_slack_survives_binary_rounding():
    start = hc.ist_seconds(dt.date(2026, 3, 2))
    bar = (start + 33300, 100.1, 100.3, 100.15, 100.2, 5, 0)  # low exactly one tick above the open
    assert 100.1 + 0.05 < 100.15  # the float trap
    assert hc.valid_candle(bar, start, start + 86400)


def test_history_upstox_32_bit_overflow_in_volume_and_oi_is_unwrapped(monkeypatch, tmp_path):
    day = "2024-04-18T00:00:00+05:30"
    body = {
        "status": "success",
        "data": {
            "candles": [
                [day, 13.2, 13.5, 12.9, 13.1, -81_000_000, -2_140_000_000],  # IDEA on a heavy day
                [day.replace("18", "19"), 13.1, 13.4, 12.8, 13.0, 650_000_000, 900],  # an ordinary day
                [day.replace("18", "22"), 13.0, 13.3, 12.7, 12.9, -(2**31) - 1, 0],  # beyond a 32-bit wrap
            ]
        },
    }
    monkeypatch.setattr(hc, "http_get", lambda url, timeout=30.0, headers=None: json.dumps(body).encode())
    candles = uh.get_candles("https://example.invalid/x")
    assert candles[0][5:] == (2**32 - 81_000_000, 2**32 - 2_140_000_000)
    assert candles[1][5:] == (650_000_000, 900)
    assert candles[2][5] == -(2**31) - 1  # not a wrap: left as sent, so the store refuses it
    assert (
        uh.unwrap_int32(-5.0) == 2**32 - 5 and uh.unwrap_int32(True) is True and uh.unwrap_int32(None) is None
    )
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "IDEA", "EQ", "NSE_EQ|IDEA"))
    assert store.save(iid, "1d", dt.date(2024, 4, 18), dt.date(2024, 4, 22), candles, True) == (2, 1)


def test_history_log_lines_stay_on_one_line(capsys):
    hc.log("[skip] X 1m 2026-01-01: HTTP 500 <html>\nbroken\r\npage")
    out = capsys.readouterr().out
    assert out.count("\n") == 1 and "HTTP 500 <html> broken page" in out


# IDEA FUT 29 DEC 26 at Upstox: daily OI exact, minute OI a wrapped 32-bit number (within -2**31..2**31).
_IDEA_DAYS = [
    # day, daily OI, raw minute OI as Upstox sends it
    (dt.date(2026, 11, 19), 3_150_000_000, 3_150_000_000 - 2**32),  # one wrap: negative
    (dt.date(2026, 11, 20), 4_720_000_000, 4_720_000_000 - 2**32),  # past 2**32: positive but 4.29B low
    (dt.date(2026, 12, 4), 6_410_000_000, 6_480_000_000 - 2 * 2**32),  # two wraps: -2.11B, negative again
    (dt.date(2026, 12, 7), 900_000, 905_000),  # small OI: untouched
]


def test_history_upstox_minute_oi_past_2_to_32_is_fixed_with_the_daily_oi():
    broker = uh.UpstoxHistory()
    candles, daily, expected = [], {}, []
    for day, day_oi, raw in _IDEA_DAYS:
        ts = hc.ist_seconds(day) + 55740
        candles.append((ts, 13.0, 13.2, 12.9, 13.1, 100, uh.unwrap_int32(raw)))  # what get_candles gives
        daily[day] = (5_000_000, day_oi)
        expected.append(raw % 2**32 + round((day_oi - raw % 2**32) / 2**32) * 2**32)
    fixed = broker.adjust_intraday(hc.Instrument("NFO", "IDEA FUT", "FUT", "k"), "1m", candles, daily)
    assert [c[6] for c in fixed] == [3_150_000_000, 4_720_000_000, 6_480_000_000, 905_000] == expected
    assert broker.adjust_intraday(None, "1m", [(None,) * 7, ("x",)], {}) == [(None,) * 7, ("x",)]


def test_history_downloader_passes_stored_daily_oi_to_the_broker(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    broker = uh.UpstoxHistory()
    day, day_oi, raw = _IDEA_DAYS[2]

    def fetch(inst, tf, start, end):
        if tf == "1d":
            return [(hc.ist_seconds(day), 13.0, 13.2, 12.9, 13.1, 100, day_oi)]
        return [(hc.ist_seconds(day) + 55740, 13.0, 13.2, 12.9, 13.1, 100, uh.unwrap_int32(raw))]

    monkeypatch.setattr(broker, "fetch", fetch)
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "IDEA FUT", "FUT", "NSE_FO|1", expiry="2026-12-29", underlying="IDEA")
    iid = store.instrument_id(inst)
    down.download(inst, iid, _walk_ctx(dt.datetime(2026, 12, 10, 19, 0, tzinfo=IST_TZ)), None)
    assert store.conn.execute("select oi from candles where timeframe='1m'").fetchall() == [(6_480_000_000,)]


def test_history_high_oi_future_gets_fresh_daily_oi_each_night(tmp_path, monkeypatch):
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    broker = uh.UpstoxHistory()
    seen, today = dt.date(2026, 10, 5), dt.date(2026, 12, 4)
    asked = []
    true_oi = 6_480_000_000  # minute OI that day, as at IDEA FUT 29 DEC 26

    def fetch(inst, tf, start, end):
        asked.append(tf)
        if tf == "1d":
            return [(hc.ist_seconds(today), 13.0, 13.2, 12.9, 13.1, 100, 6_410_000_000)]
        return [
            (hc.ist_seconds(today) + 55740, 13.0, 13.2, 12.9, 13.1, 100, uh.unwrap_int32(true_oi - 2 * 2**32))
        ]

    monkeypatch.setattr(broker, "fetch", fetch)
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "IDEA FUT", "FUT", "NSE_FO|1", expiry="2026-12-29", underlying="IDEA")
    iid = store.instrument_id(inst)
    # First seen in October with a small OI; last night's minute OI was already 3.3 billion (one wrap undone).
    store.save(iid, "1d", seen, seen, [(hc.ist_seconds(seen), 13, 13.2, 12.9, 13.1, 100, 900_000_000)], False)
    store.save(
        iid,
        "1m",
        dt.date(2026, 12, 3),
        dt.date(2026, 12, 3),
        [(hc.ist_seconds(dt.date(2026, 12, 3)) + 55740, 13, 13.2, 12.9, 13.1, 100, 3_300_000_000)],
        True,
    )
    assert store.latest_oi(iid) == 3_300_000_000
    plan = " ".join(
        str(r)
        for r in store.conn.execute(
            "EXPLAIN QUERY PLAN SELECT oi FROM candles "
            "WHERE instrument_id=? AND timeframe=? ORDER BY ts DESC LIMIT 1",
            (iid, "1m"),
        )
    )
    assert "TEMP B-TREE" not in plan  # a primary-key seek, also with millions of candles
    down.download(inst, iid, _walk_ctx(dt.datetime(2026, 12, 4, 19, 0, tzinfo=IST_TZ)), None)
    assert asked[0] == "1d"  # daily OI fetched again although the contract was seen before
    minute = store.conn.execute(
        "select oi from candles where timeframe='1m' and ts=?", (hc.ist_seconds(today) + 55740,)
    ).fetchone()
    assert minute == (true_oi,)  # anchored on today's daily OI, not left 8.59 billion low
    small = hc.Instrument("NFO", "SBIN FUT", "FUT", "NSE_FO|2", expiry="2026-12-29", underlying="SBIN")
    assert (
        broker.refresh_daily(small, True, False, 40_000_000) is False
    )  # ordinary contracts: no extra request
    assert broker.refresh_daily(dataclasses.replace(small, underlying="X"), True, False, uh.HIGH_OI) is True


def test_history_latest_oi_takes_the_larger_of_daily_and_minute(tmp_path):
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(
        hc.Instrument("NFO", "IDEA FUT", "FUT", "1", expiry="2026-12-29", underlying="IDEA")
    )
    day = hc.ist_seconds(dt.date(2026, 11, 20))
    store.save(
        iid,
        "1d",
        dt.date(2026, 11, 20),
        dt.date(2026, 11, 20),
        [(day, 12, 13, 11, 12, 100, 3_900_000_000)],
        True,
    )
    # The newest minute has crossed 2**32 and reads low after one unwrap.
    store.save(
        iid,
        "1m",
        dt.date(2026, 11, 20),
        dt.date(2026, 11, 20),
        [(day + 55800, 12, 13, 11, 12, 10, 420_000_000)],
        True,
    )
    assert store.latest_oi(iid) == 3_900_000_000
    assert (
        uh.UpstoxHistory().refresh_daily(
            hc.Instrument("NFO", "IDEA FUT", "FUT", "1", underlying="IDEA"), True, False, store.latest_oi(iid)
        )
        is True
    )
    assert store.latest_oi(store.instrument_id(hc.Instrument("NSE", "NEW", "EQ", "2"))) == 0


def test_history_expiry_intraday_failure_is_retried_the_same_evening(tmp_path, monkeypatch):
    expiry = dt.date(2026, 12, 29)
    monkeypatch.setattr(hc, "now_ist", lambda: dt.datetime(2026, 12, 29, 19, 30, tzinfo=IST_TZ))
    day = hc.ist_seconds(expiry) + 55740
    answer = {"fail": True}

    def intraday(inst, tf):
        if answer["fail"]:
            raise hc.TemporaryError("intraday down")
        return [(day, 2, 2, 2, 2, 5, 9)]

    broker = _expiry_broker(monkeypatch, intraday)
    down, store = _downloader(tmp_path, broker)
    inst = hc.Instrument("NFO", "R", "CE", "NSE_FO|4", expiry=expiry.isoformat(), underlying="NIFTY")
    iid = store.instrument_id(inst)
    ctx = _walk_ctx(dt.datetime(2026, 12, 29, 19, 0, tzinfo=IST_TZ))
    down.walk(inst, iid, "1m", dt.date(2026, 12, 1), ctx)
    assert store.conn.execute("select complete, fetched_at from progress").fetchone() == (0, 0)
    answer["fail"] = False
    later = _walk_ctx(dt.datetime(2026, 12, 29, 20, 0, tzinfo=IST_TZ))  # a second run that evening
    down.walk(inst, iid, "1m", dt.date(2026, 12, 1), later)
    assert store.conn.execute("select complete, rows from progress").fetchone() == (1, 2)


def test_history_rate_limiter_keeps_spacing_longer_than_its_windows(monkeypatch):
    clock = {"t": 1000.0}
    monkeypatch.setattr(hc.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(hc, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    limiter = hc.RateLimiter(hc.RateLimit(windows=((1.0, 3),), min_gap_sec=0.5))
    for _ in range(3):
        limiter.slow_down()  # penalty 1 -> 2 -> 4 seconds, longer than the 1-second window
    limiter.wait()
    first = clock["t"]
    limiter.wait()
    assert clock["t"] - first >= 4.5  # gap plus penalty, not forgotten after one second
    gap_only = hc.RateLimiter(hc.RateLimit(min_gap_sec=1.5))  # no windows at all
    gap_only.wait()
    first = clock["t"]
    gap_only.wait()
    assert clock["t"] - first >= 1.5


def test_history_counts_above_64_bits_are_rejected_not_crashing_sqlite(tmp_path):
    start = hc.ist_seconds(dt.date(2026, 3, 2))
    ts = start + 33300
    assert hc.valid_candle((ts, 1, 2, 0.5, 1.5, 2**63, 0), start, start + 86400) is None
    assert hc.valid_candle((ts, 1, 2, 0.5, 1.5, 5, float(2**64)), start, start + 86400) is None
    assert hc.valid_candle((ts, 1, 2, 0.5, 1.5, 2**63 - 1, 0), start, start + 86400)[5] == 2**63 - 1
    store = hc.Store(tmp_path / "h.db", "upstox")
    iid = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", "a"))
    day = dt.date(2026, 3, 2)
    assert store.save(iid, "1m", day, day, [(ts, 1, 2, 0.5, 1.5, 2**63, 0)], True) == (0, 1)


def test_history_broken_instrument_counts_as_a_failed_chunk(tmp_path, monkeypatch):
    broker = uh.UpstoxHistory()
    down, store = _downloader(tmp_path, broker)

    def broken(inst, iid, ctx, start):
        raise RuntimeError("unexpected answer")

    monkeypatch.setattr(down, "download", broken)
    now = dt.datetime(2026, 3, 2, 19, 0, tzinfo=IST_TZ)
    status = down.run([hc.Instrument("NSE", "TCS", "EQ", "a")], None, {"min_free_gb": 0}, now, hc.Calendar())
    assert status == "done" and down.counts["chunks_failed"] == 1  # so no sync marker is written


def test_history_export_keeps_two_tokens_with_the_same_symbol(tmp_path):
    store = hc.Store(tmp_path / "upstox" / "upstox_history.db", "upstox")
    day = dt.date(2026, 3, 2)
    for token, volume in (("old", 10), ("new", 20)):
        iid = store.instrument_id(hc.Instrument("NSE", "TCS", "EQ", token))
        store.save(iid, "1m", day, day, [(hc.ist_seconds(day) + 33300, 1, 2, 0.5, 1.5, volume, 0)], True)
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 2
    manifest = json.loads((tmp_path / "out" / "1m" / "manifest.json").read_text())
    assert len(manifest) == 2 and len({m["instrument_id"] for m in manifest.values()}) == 2
    assert hc.export_parquet(store, tmp_path / "out", "1m", None) == 2  # a rerun keeps the same names
    assert len(json.loads((tmp_path / "out" / "1m" / "manifest.json").read_text())) == 2


def test_history_upstox_oi_fix_counts_exactly_half_a_wrap_as_one_wrap():
    day = dt.date(2025, 1, 1)
    ts = hc.ist_seconds(day) + 33300
    fixed = uh.UpstoxHistory().adjust_intraday(None, "1m", [(ts, 1, 1, 1, 1, 0, 0)], {day: (0, 2**31)})
    assert fixed[0][6] == 2**32  # Python's round() would round 0.5 down to even and leave 0


def test_history_valid_candle_refuses_absurd_prices():
    start = hc.ist_seconds(dt.date(2026, 3, 2))
    ts = start + 33300
    assert hc.valid_candle((ts, 1e15, 1e15, 1e15, 1e15, 0, 0), start, start + 86400) is None
    assert hc.valid_candle((ts, 1e14, 1e14, 1e14, 1e14, 0, 0), start, start + 86400)


# Angel One: the real AngelOneHistory with a fake SmartAPI client.

ANGEL_LISTED = dt.date(2023, 3, 1)  # the fake broker has no data before this day


def _angel_days(start, end):
    d = max(start, ANGEL_LISTED)
    while d <= min(end, dt.datetime.now(IST_TZ).date() - dt.timedelta(days=1)):
        if d.weekday() < 5:
            yield d
        d += dt.timedelta(days=1)


class _FakeSmartApi:
    def __init__(self, script=None):
        self.calls = []
        self.script = list(script or [])  # answers or exceptions for the first calls

    def getCandleData(self, params):
        self.calls.append(dict(params))
        if self.script:
            action = self.script.pop(0)
            if isinstance(action, Exception):
                raise action
            if action is not None:
                return action
        start, end = (dt.date.fromisoformat(params[k][:10]) for k in ("fromdate", "todate"))
        base = 20000.0 if params["symboltoken"] == "99926033" else 100.0
        rows = []
        for d in _angel_days(start, end):
            if params["interval"] == "ONE_DAY":
                rows.append([f"{d.isoformat()}T00:00:00+05:30", base, base + 1, base - 1, base + 0.5, 30])
            else:
                for minute in (15, 16, 17):
                    stamp = dt.datetime(d.year, d.month, d.day, 9, minute, tzinfo=IST_TZ).isoformat()
                    rows.append([stamp, base, base + 1, base - 1, base + 0.5, 10])
        return {"status": True, "message": "SUCCESS", "errorcode": "", "data": rows}


@pytest.fixture
def angel_env(tmp_path, monkeypatch):
    for k, v in {
        "SQ4_API_KEY": "k1",
        "SQ4_CLIENT_CODE": "c1",
        "SQ4_PIN": "1234",
        "SQ4_TOTP_SECRET": "S",
    }.items():
        monkeypatch.setenv(k, v)
    hc.STOP.clear()
    monkeypatch.setattr(hc, "sleep", lambda s: None)
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    monkeypatch.setattr(hc, "start_watchdog", lambda: None)
    monkeypatch.setattr(hc, "read_holiday_file", lambda path=None: set())
    scrips = [
        {
            "token": "2885",
            "symbol": "RELIANCE-EQ",
            "name": "RELIANCE",
            "instrumenttype": "",
            "exch_seg": "NSE",
        },
        {"token": "11536", "symbol": "TCS-EQ", "name": "TCS", "instrumenttype": "", "exch_seg": "NSE"},
        {
            "token": "99926033",
            "symbol": "Nifty 200",
            "name": "NIFTY 200",
            "instrumenttype": "AMXIDX",
            "exch_seg": "NSE",
        },
        {
            "token": "3045",
            "symbol": "SBIN-BE",
            "name": "SBIN",
            "instrumenttype": "",
            "exch_seg": "NSE",
        },  # not EQ
        {
            "token": "500325",
            "symbol": "RELIANCE",
            "name": "RELIANCE",
            "instrumenttype": "",
            "exch_seg": "BSE",
        },
        {
            "token": "35000",
            "symbol": "BANKNIFTY29DEC2669400CE",
            "name": "BANKNIFTY",
            "instrumenttype": "OPTIDX",
            "exch_seg": "NFO",
            "expiry": "29DEC2026",
            "strike": "6940000.000000",
            "lotsize": "30",
        },
        {
            "token": "36687",
            "symbol": "SBIN29DEC26FUT",
            "name": "SBIN",
            "instrumenttype": "FUTSTK",
            "exch_seg": "NFO",
            "expiry": "29DEC2026",
            "strike": "-1.000000",
            "lotsize": "750",
        },
        {
            "token": "1",
            "symbol": "BAD",
            "name": "BAD",
            "instrumenttype": "FUTSTK",
            "exch_seg": "NFO",
            "expiry": "N/A",
        },
    ]
    monkeypatch.setattr(ah, "_fetch_scrips", lambda: scrips)
    state = {"client": _FakeSmartApi(), "logins": 0}

    def fake_login(creds):
        assert creds == {
            "ANGEL_API_KEY": "k1",
            "ANGEL_CLIENT_CODE": "c1",
            "ANGEL_PIN": "1234",
            "ANGEL_TOTP_SECRET": "S",
        }
        state["logins"] += 1
        return state["client"]

    monkeypatch.setattr(ah, "_login_once", fake_login)
    return tmp_path, state


def _angel_run(tmp_path, *extra, timeframe="1m"):
    return ah.main(
        [
            "--data-dir",
            str(tmp_path),
            "--env-prefix",
            "SQ4",
            "run",
            "--symbols",
            "RELIANCE",
            "tcs",
            "--index",
            "nifty 200",
            "--timeframe",
            timeframe,
            *extra,
        ]
    )


def _angel_db(tmp_path):
    return sqlite3.connect(tmp_path / "angelone" / "angelone_history.db")


def _angel_rows(per_day=3):
    return per_day * sum(1 for _ in _angel_days(ANGEL_LISTED, dt.datetime.now(IST_TZ).date()))


def test_history_angel_master_parses_equities_indices_and_derivatives(angel_env):
    master = {i.symbol: i for i in ah.AngelOneHistory().instrument_master()}
    assert master["RELIANCE"].exchange in ("NSE", "BSE") and "SBIN" not in master  # BE series left out
    assert master["NIFTY 200"].kind == "INDEX" and master["NIFTY 200"].token == "99926033"
    option = master["BANKNIFTY29DEC2669400CE"]
    assert (option.kind, option.expiry, option.strike, option.lot_size, option.group) == (
        "CE",
        "2026-12-29",
        69400.0,
        30,
        "idxopt",
    )
    assert master["SBIN29DEC26FUT"].group == "futures" and "BAD" not in master


def test_history_angel_full_run_rerun_and_broker_identity(angel_env):
    tmp_path, state = angel_env
    assert _angel_run(tmp_path) == 0
    c = _angel_db(tmp_path)
    per = dict(
        c.execute(
            "SELECT i.symbol, COUNT(*) FROM candles c JOIN instruments i ON i.id=c.instrument_id "
            "WHERE c.timeframe='1m' GROUP BY 1"
        )
    )
    assert per == {"RELIANCE": _angel_rows(), "TCS": _angel_rows(), "NIFTY 200": _angel_rows()}
    assert c.execute("SELECT COUNT(*) FROM candles WHERE timeframe='1d'").fetchone()[0] == 3 * _angel_rows(1)
    assert c.execute("SELECT DISTINCT broker FROM v_candles").fetchall() == [("angelone",)]
    assert (
        c.execute("SELECT MIN(ist) FROM v_candles WHERE symbol='TCS' AND timeframe='1m'")
        .fetchone()[0]
        .startswith("2023-03-01 09:15")
    )
    minute = [p for p in state["client"].calls if p["interval"] == "ONE_MINUTE"]
    spans = {
        (dt.date.fromisoformat(p["todate"][:10]) - dt.date.fromisoformat(p["fromdate"][:10])).days
        for p in minute
    }
    assert max(spans) <= 29  # a 30-day window, the SmartAPI 1-minute limit
    # The daily pass found the listing day, so no 1-minute window before it was asked for.
    assert min(dt.date.fromisoformat(p["fromdate"][:10]) for p in minute) >= ANGEL_LISTED
    calls = len(state["client"].calls)
    assert _angel_run(tmp_path) == 0
    assert len(state["client"].calls) == calls and state["logins"] == 1  # synced: no request, no login
    assert [r[0] for r in c.execute("SELECT status FROM downloads ORDER BY id")] == ["done"]


def test_history_angel_minute_walk_stops_after_a_year_without_candles(angel_env, monkeypatch):
    tmp_path, state = angel_env
    original = _FakeSmartApi.getCandleData

    def daily_since_2010(self, params):
        answer = original(self, params)
        if params["interval"] == "ONE_DAY":  # daily history reaches 2010, minute history only 2023-03
            start = max(dt.date.fromisoformat(params["fromdate"][:10]), dt.date(2010, 1, 4))
            end = min(dt.date.fromisoformat(params["todate"][:10]), ANGEL_LISTED - dt.timedelta(days=1))
            day = start
            while day <= end:
                if day.weekday() < 5:
                    answer["data"].append([f"{day.isoformat()}T00:00:00+05:30", 50, 51, 49, 50.5, 10])
                day += dt.timedelta(days=1)
        return answer

    monkeypatch.setattr(_FakeSmartApi, "getCandleData", daily_since_2010)
    assert ah.main(["--data-dir", str(tmp_path), "--env-prefix", "SQ4", "run", "--symbols", "TCS"]) == 0
    minute = [
        dt.date.fromisoformat(p["fromdate"][:10])
        for p in state["client"].calls
        if p["interval"] == "ONE_MINUTE"
    ]
    oldest = min(minute)
    assert dt.date(2021, 12, 1) < oldest < ANGEL_LISTED  # about 365 empty days past the listing, not to 2010
    assert sum(1 for d in minute if d < ANGEL_LISTED) == 13  # ceil(365 / 30) empty windows


def test_history_angel_interrupted_run_resumes_without_duplicates(angel_env, monkeypatch):
    tmp_path, state = angel_env
    original = _FakeSmartApi.getCandleData

    def stopping(self, params):
        if len(self.calls) == 20:
            hc.STOP.set()
        return original(self, params)

    monkeypatch.setattr(_FakeSmartApi, "getCandleData", stopping)
    assert _angel_run(tmp_path) == 0
    c = _angel_db(tmp_path)
    assert c.execute("SELECT status FROM downloads").fetchone()[0] == "stopped"
    partial = c.execute("SELECT COUNT(*) FROM candles WHERE timeframe='1m'").fetchone()[0]
    assert 0 < partial < 3 * _angel_rows()
    monkeypatch.setattr(_FakeSmartApi, "getCandleData", original)
    assert _angel_run(tmp_path) == 0
    assert c.execute("SELECT COUNT(*) FROM candles WHERE timeframe='1m'").fetchone()[0] == 3 * _angel_rows()


def test_history_angel_errors_retry_relogin_skip_and_fill_next_run(angel_env):
    tmp_path, state = angel_env
    smart = importlib.import_module("SmartApi.smartExceptions")
    state["client"] = _FakeSmartApi(
        script=[
            smart.DataException(
                "Couldn't parse the JSON response: b'Access denied because of exceeding access rate'"
            ),
            smart.TokenException("Invalid Token"),
            {
                "status": False,
                "message": "Something Went Wrong, Please Try After Sometime",
                "errorcode": "AB1004",
            },
            {
                "status": False,
                "message": "Invalid symboltoken",
                "errorcode": "AB9999",
            },  # permanent: chunk skipped
        ]
    )
    assert _angel_run(tmp_path, timeframe="1d") == 0
    assert state["logins"] == 2  # TokenException -> one re-login; "symboltoken" is no session error
    c = _angel_db(tmp_path)
    assert c.execute("SELECT COUNT(*) FROM errors WHERE message LIKE '%AB9999%'").fetchone()[0] == 1
    assert c.execute("SELECT COUNT(*) FROM candles").fetchone()[0] < 3 * _angel_rows(1)
    assert _angel_run(tmp_path, timeframe="1d") == 0  # the skipped chunk has no progress row: asked again
    assert c.execute("SELECT COUNT(*) FROM candles").fetchone()[0] == 3 * _angel_rows(1)


def test_history_angel_refused_or_missing_login_stops_with_78(angel_env, monkeypatch):
    tmp_path, state = angel_env
    attempts = []

    def refused(creds):
        attempts.append(1)
        raise recorder_common.refusal("generateSession failed", "Invalid PIN")

    monkeypatch.setattr(ah, "_login_once", refused)
    monkeypatch.setattr(recorder_common.time, "sleep", lambda s: None)
    assert _angel_run(tmp_path) == hc.EXIT_LOGIN_REFUSED
    assert len(attempts) == 2  # recorder_common.login: at most two attempts, never more
    assert _angel_db(tmp_path).execute("SELECT status FROM downloads").fetchone()[0] == "login_refused"
    monkeypatch.delenv("SQ4_PIN")
    monkeypatch.setattr(recorder_common, "load_dotenv", lambda *a, **k: None)
    assert _angel_run(tmp_path) == hc.EXIT_LOGIN_REFUSED
    assert len(attempts) == 2  # a missing key never reaches the broker


def test_history_angel_timeframes_stay_apart_and_export_parquet(angel_env, capsys):
    tmp_path, _ = angel_env
    assert _angel_run(tmp_path, timeframe="1d") == 0
    assert _angel_run(tmp_path, timeframe="1m") == 0
    c = _angel_db(tmp_path)
    assert dict(c.execute("SELECT timeframe, COUNT(*) FROM candles GROUP BY 1")) == {
        "1d": 3 * _angel_rows(1),
        "1m": 3 * _angel_rows(),
    }
    assert c.execute("SELECT value FROM meta WHERE key='chunks:1d'").fetchone() == ("days:2000",)
    assert ah.main(["--data-dir", str(tmp_path), "stats"]) == 0
    out = capsys.readouterr().out
    assert "broker: angelone" in out and "chunks still failing (retried next run): 0" in out
    assert "equity/index trading days without 1m data: 0" in out
    assert ah.main(["--data-dir", str(tmp_path), "export", "--timeframe", "1m"]) == 0
    folder = tmp_path / "angelone" / "parquet" / "1m"
    manifest = json.loads((folder / "manifest.json").read_text())
    assert set(manifest) == {"NSE_RELIANCE.parquet", "NSE_TCS.parquet", "NSE_NIFTY_200.parquet"}
    table = pq.read_table(folder / "NSE_TCS.parquet")
    assert table.num_rows == _angel_rows() == manifest["NSE_TCS.parquet"]["rows"]
    assert set(table.column("broker").to_pylist()) == {"angelone"}
    assert hc.sha256_file(folder / "NSE_TCS.parquet") == manifest["NSE_TCS.parquet"]["sha256"]


def test_history_angel_classifies_errors():
    assert isinstance(ah.classify("Access denied because of exceeding access rate"), hc.RateLimited)
    assert isinstance(ah.classify("Invalid Token", "AG8001"), hc.SessionExpired)
    assert isinstance(ah.classify("Token Expired"), hc.SessionExpired)
    assert isinstance(ah.classify("Something Went Wrong", "AB1004"), hc.TemporaryError)
    assert isinstance(ah.classify("Invalid symboltoken", "AB9999"), hc.PermanentError)
    assert set(ah.INTERVALS) == set(ah.CHUNKS)
    assert ah.candle_seconds("2024-01-01T09:15:00+05:30") == ah.candle_seconds("2024-01-01T09:15:00")
    assert ah.candle_seconds("garbage") is None and ah.scrip_expiry("N/A") == ""


# --- Telegram Updates (Offline, Mocked HTTP) ---


def _telegram(tmp_path, monkeypatch, configured=True):
    """Set up telegram_notify with test settings and a fake Bot API; return (module, settings, sent)."""
    import telegram_notify as tn

    env = {
        "DATA_SOURCE": "kotak",
        "RECORDINGS_DIR": str(tmp_path),
        "FILE_PREFIX": "kotak_full_",
        "EOD_DB_PATH": str(tmp_path / "eod.db"),
        "TELEGRAM_BOT_TOKEN": "123456:SECRET-TOKEN-abcdefghijklmnop" if configured else "",
        "TELEGRAM_CHAT_ID": "42",
    }
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    settings = tn.Settings()
    settings.data_dir = tmp_path
    sent = []

    class Reply:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def read(self):
            return self.body

    def fake_urlopen(request, timeout):
        sent.append(json.loads(request.data)["text"])
        return Reply(b'{"ok": true}')

    monkeypatch.setattr(tn.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(tn.time, "sleep", lambda _: None)
    return tn, settings, sent


def test_telegram_is_silent_and_succeeds_without_configuration(tmp_path, monkeypatch, capsys):
    tn, settings, sent = _telegram(tmp_path, monkeypatch, configured=False)
    assert tn.cmd_test(settings) == 0 and sent == []
    assert "not set" in capsys.readouterr().out


def test_env_and_holiday_files_with_a_utf8_bom_are_read(tmp_path, monkeypatch):
    import telegram_notify as tn

    env = tmp_path / ".env"
    env.write_bytes(b"\xef\xbb\xbfDR_TEST_BOM_KEY=hello\n")
    monkeypatch.delenv("DR_TEST_BOM_KEY", raising=False)
    tn.load_dotenv_file(env)
    assert os.environ.pop("DR_TEST_BOM_KEY", None) == "hello"
    (tmp_path / "nse_holidays.txt").write_bytes(b"\xef\xbb\xbf2026-01-26  # Republic Day\n")
    assert is_listed_holiday(tmp_path, dt.date(2026, 1, 26))
    settings = SimpleNamespace(data_dir=tmp_path)
    assert tn.is_holiday(settings, dt.date(2026, 1, 26))
    monkeypatch.setattr(eod_loader, "DATA", tmp_path)
    assert eod_loader.holidays() == {"2026-01-26"}


def test_telegram_env_parsing_token_check_and_manifest_based_status(tmp_path, monkeypatch, capsys):
    import telegram_notify as tn

    env_file = tmp_path / ".env"
    env_file.write_text("TG_A=abc # note\nTG_B='x # y'\nTG_C=\"q\"  # c\n")
    for key in ("TG_A", "TG_B", "TG_C"):
        monkeypatch.delenv(key, raising=False)
    tn.load_dotenv_file(env_file)
    assert (os.environ["TG_A"], os.environ["TG_B"], os.environ["TG_C"]) == ("abc", "x # y", "q")

    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    settings.token = "123:short # comment"
    assert tn.cmd_test(settings) == 1 and sent == []
    assert "123" not in capsys.readouterr().out

    settings.token = "123456:SECRET-TOKEN-abcdefghijklmnop"
    day = dt.date(2026, 1, 5)
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date=day.isoformat())
    w.add(_band_tick(1767585600))
    w.close()
    conn = sqlite3.connect(p)
    conn.execute("UPDATE session_meta SET finalized=1")  # flag set, but no manifest was published
    conn.commit()
    conn.close()
    assert tn.cmd_report(settings, day, False) == 0
    assert sent[-1].startswith("❌") and "NOT finalized" in sent[-1]


def test_telegram_send_retries_and_never_prints_the_token(tmp_path, monkeypatch, capsys):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    calls = []

    def failing(request, timeout):
        calls.append(request.full_url)
        raise _urlerr.URLError(f"cannot reach {request.full_url}")

    monkeypatch.setattr(tn.urllib.request, "urlopen", failing)
    assert tn.cmd_test(settings) == 1
    assert len(calls) == 3
    assert "SECRET" not in capsys.readouterr().out


def test_telegram_rate_limit_does_not_sleep_after_the_last_attempt(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    sleeps = []
    monkeypatch.setattr(tn.time, "sleep", sleeps.append)

    def limited(request, timeout):
        raise _urlerr.HTTPError(
            request.full_url, 429, "Too Many Requests", {}, io.BytesIO(b'{"parameters": {"retry_after": 7}}')
        )

    monkeypatch.setattr(tn.urllib.request, "urlopen", limited)
    assert tn.cmd_test(settings) == 1
    assert sleeps == [7, 7]


def test_telegram_tolerates_null_retry_after_non_object_answers_and_state(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    sleeps = []
    monkeypatch.setattr(tn.time, "sleep", sleeps.append)
    for body in (b'{"parameters": {"retry_after": null}}', b"[]", b'{"parameters": []}'):

        def limited(request, timeout, body=body):
            raise _urlerr.HTTPError(request.full_url, 429, "Too Many Requests", {}, io.BytesIO(body))

        monkeypatch.setattr(tn.urllib.request, "urlopen", limited)
        sleeps.clear()
        assert tn.cmd_test(settings) == 1
        assert sleeps == [5, 5], body

    class Reply(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

    monkeypatch.setattr(tn.urllib.request, "urlopen", lambda request, timeout: Reply(b"[]"))
    assert tn.cmd_test(settings) == 1  # a non-object answer is a failed send, not a crash
    for content in ("[]", "null", "123"):
        (tmp_path / f"telegram_{settings.source}_state.json").write_text(content)
        assert tn._load_state(settings) == {}


def test_telegram_day_report_summarises_the_finalized_session(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    day = dt.date(2026, 1, 5)
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date=day.isoformat())
    w.add(_band_tick(1767585600, upper=110.0, lower=90.0))
    w.add({"type": "DISCONNECT", "ts": 1767585601})
    w.add({"type": "RECONNECT", "ts": 1767585631, "gap_sec": 30.0})
    w.add(_band_tick(1767585632, upper=121.0, lower=99.0))
    w.close()
    finalize(p, export_parquet=True)
    assert tn.cmd_report(settings, day, False) == 0
    text = sent[0]
    assert text.startswith("⚠️ KOTAK") and "finalized" in text
    assert "Ticks: 2" in text and "Circuit bands: 2 rows (1 changes)" in text
    assert "1 disconnects (30 s gap)" in text and "6 Parquet files" in text
    assert "SECRET" not in text


def test_telegram_report_flags_a_missing_trading_day_but_not_a_holiday(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    assert tn.cmd_report(settings, dt.date(2026, 1, 5), False) == 0  # Monday, no file
    assert sent and sent[0].startswith("❌") and "no recording file" in sent[0]
    (tmp_path / "nse_holidays.txt").write_text("2026-01-06\n")
    assert tn.cmd_report(settings, dt.date(2026, 1, 6), False) == 0
    assert tn.cmd_report(settings, dt.date(2026, 1, 10), False) == 0  # Saturday
    assert len(sent) == 1


def test_telegram_watch_without_config_keeps_state_and_report_checks_parquet_files(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch, configured=False)
    assert tn.cmd_watch(settings, dt.datetime(2026, 1, 5, 10, 0, tzinfo=tn.IST)) == 0
    assert not tn._state_path(settings).exists()

    env_file = tmp_path / ".env"
    env_file.write_text("export TG_X=1\n")
    monkeypatch.delenv("TG_X", raising=False)
    tn.load_dotenv_file(env_file)
    assert os.environ["TG_X"] == "1"

    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    day = dt.date(2026, 1, 5)
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date=day.isoformat())
    w.add(_band_tick(1767585600))
    w.close()
    m = finalize(p, export_parquet=True)
    (tmp_path / m["parquet"]["depth"]["file"]).unlink()
    assert tn.cmd_report(settings, day, False) == 0
    assert sent[-1].startswith("❌") and "PROBLEM: depth Parquet missing" in sent[-1]


def test_report_flags_a_manifest_without_parquet_and_unit_paths_keep_dollar(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    db = tmp_path / "kotak_full_2026-01-05.db"
    db.write_bytes(b"x")
    db.with_suffix(".manifest.json").write_text(
        json.dumps({"finalized": True, "file": db.name, "parquet": {}})
    )
    assert tn.manifest_status(db).startswith("PROBLEM")
    assert hc.systemd_quote("/data/my$dir", command=False) == "/data/my$dir"
    assert hc.systemd_quote("/data/my$dir") == "/data/my$$dir"


def test_report_for_archived_session_with_a_problem_is_not_marked_ok(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    day = dt.date(2026, 1, 5)
    manifest = tmp_path / f"kotak_full_{day}.manifest.json"
    entry = {"file": f"kotak_full_{day}.ticks.parquet", "size_bytes": 3}
    head = {"finalized": True, "file": f"kotak_full_{day}.db"}
    manifest.write_text(json.dumps({**head, "parquet": {"ticks": entry, "depth": "bad"}}))
    report = tn.build_report(settings, day)
    assert report.startswith("❌") and "PROBLEM" in report
    (tmp_path / entry["file"]).write_bytes(b"abc")
    manifest.write_text(json.dumps({**head, "parquet": {"ticks": entry}}))
    assert tn.build_report(settings, day).startswith("✅")
    for broken in ("{not json", "[]"):
        manifest.write_text(broken)
        assert tn.build_report(settings, day).startswith("❌")
    for parquet in ("bad", [1, 2]):  # non-empty, but not a mapping of artifacts
        manifest.write_text(json.dumps({**head, "parquet": parquet}))
        report = tn.build_report(settings, day)
        assert report.startswith("❌") and "malformed" in report


def test_telegram_morning_catch_up_reports_the_previous_trading_day(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    (tmp_path / "nse_holidays.txt").write_text("2026-01-02\n")  # Friday holiday
    monday_morning = dt.datetime(2026, 1, 5, 9, 0, tzinfo=tn.IST)
    assert tn.report_day(settings, monday_morning) == dt.date(2026, 1, 1)
    assert tn.report_day(settings, monday_morning.replace(hour=16)) == dt.date(2026, 1, 5)
    monkeypatch.setattr(tn, "unit_status", lambda unit: {"Result": "start-limit-hit", "ExecMainStatus": "1"})
    assert tn.cmd_failed(settings, "data-recorder-kotak-api.service") == 0
    assert "reset-failed data-recorder-kotak-api.service" in sent[-1]


def test_telegram_weekend_catch_up_reports_friday_once(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    clock = {"now": dt.datetime(2026, 1, 10, 17, 0, tzinfo=tn.IST)}  # Saturday evening, after a reboot
    monkeypatch.setattr(tn, "now_ist", lambda: clock["now"])
    assert tn.report_day(settings, clock["now"]) == dt.date(2026, 1, 9)  # the Friday that was missed
    assert tn.cmd_report(settings, None, False) == 0 and len(sent) == 1 and "2026-01-09" in sent[-1]
    assert tn.cmd_report(settings, None, False) == 0 and len(sent) == 1  # not sent twice
    (tmp_path / "nse_holidays.txt").write_text("2026-01-12\n")
    clock["now"] = dt.datetime(2026, 1, 12, 16, 0, tzinfo=tn.IST)  # Monday holiday: the timer still runs
    assert tn.cmd_report(settings, None, False) == 0 and len(sent) == 1
    assert tn.cmd_report(settings, dt.date(2026, 1, 9), False) == 0 and len(sent) == 2  # explicit date


def test_telegram_bad_stale_setting_falls_back_instead_of_crashing(tmp_path, monkeypatch, capsys):
    import telegram_notify as tn

    for raw in ("5m", "nan", "-3", "0"):
        monkeypatch.setenv("TELEGRAM_STALE_SEC", raw)
        assert tn.Settings().stale_sec == 300.0
    assert "not a positive number" in capsys.readouterr().out
    monkeypatch.setenv("TELEGRAM_STALE_SEC", "120")
    assert tn.Settings().stale_sec == 120.0


def test_telegram_manifest_entry_without_a_name_or_with_a_boolean_size_is_a_problem(tmp_path):
    import telegram_notify as tn

    db = tmp_path / "kotak_full_2026-01-05.db"
    db.write_bytes(b"x")
    (tmp_path / "t.parquet").write_bytes(b"a")
    manifest = db.with_suffix(".manifest.json")
    for entry in (
        {"file": "", "size_bytes": tmp_path.stat().st_size},  # would point at the directory
        {"file": "t.parquet", "size_bytes": True},  # True == 1 in Python
    ):
        manifest.write_text(json.dumps({"finalized": True, "file": db.name, "parquet": {"ticks": entry}}))
        assert tn.manifest_status(db).startswith("PROBLEM"), entry
    manifest.write_text(
        json.dumps(
            {"finalized": True, "file": db.name, "parquet": {"ticks": {"file": "t.parquet", "size_bytes": 1}}}
        )
    )
    assert not tn.manifest_status(db).startswith("PROBLEM")


def test_telegram_report_counts_auth_errors_as_warnings(tmp_path):
    import telegram_notify as tn

    db = tmp_path / "openalgo_full_2026-01-05.db"
    w = FullDepthWriter(db, "OPENALGO", flush_size=1)
    w.add_feed_event("AUTH_ERROR", 1000.0, None, "authentication failed")
    w.add_feed_event("FEED_WARNING", 1001.0, None, "x")
    w.close()
    assert tn.session_stats(db)["warnings"] == 2


def test_telegram_watch_alerts_once_and_reports_recovery(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    day = dt.date(2026, 1, 5)
    at = lambda hh, mm: dt.datetime(2026, 1, 5, hh, mm, tzinfo=tn.IST)
    p = tmp_path / f"kotak_full_{day}.db"
    w = FullDepthWriter(p, "KOTAK", flush_size=1, trade_date=day.isoformat())
    w.add(_band_tick(at(10, 0).timestamp()))
    w.flush()
    assert tn.cmd_watch(settings, at(10, 3)) == 0 and sent == []  # 3 minutes: fine
    assert tn.cmd_watch(settings, at(10, 6)) == 0 and "silent" in sent[-1]
    assert tn.cmd_watch(settings, at(10, 11)) == 0 and len(sent) == 1  # no repeat
    w.add(_band_tick(at(10, 12).timestamp()))
    w.flush()
    assert tn.cmd_watch(settings, at(10, 13)) == 0 and "recording again" in sent[-1]
    assert tn.cmd_watch(settings, at(16, 0)) == 0 and len(sent) == 2  # after market hours
    w.close()


def test_telegram_failure_alert_explains_a_refused_login(tmp_path, monkeypatch):
    tn, settings, sent = _telegram(tmp_path, monkeypatch)
    monkeypatch.setattr(tn, "unit_status", lambda unit: {"Result": "exit-code", "ExecMainStatus": "78"})
    assert tn.cmd_failed(settings, "data-recorder-kotak-recorder.service") == 0
    assert (
        "refused the login" in sent[0]
        and "sudo systemctl start data-recorder-kotak-recorder.service" in sent[0]
    )


# --- Installer ---


def test_install_sh_never_lets_root_follow_a_planted_link(tmp_path):
    import subprocess

    install = os.path.join(os.path.dirname(os.path.abspath(__file__)), "install.sh")
    with open(install, encoding="utf-8") as handle:
        script = handle.read()
    body = script.split("# --- Directories, env file and API token ---", 1)[1].split(
        "# --- Systemd units ---"
    )[0]
    # Inside the directories the services can write, only the service account creates anything.
    assert (
        'as_service install -d -m 0750 "$RECORDINGS" "$RECORDINGS/snapshots" "$BASE/data" "$BASE/logs"'
        in body
    )
    assert 'install -d -m 0750 -o "$RUN_UID" -g "$RUN_GID" \\\n  "$RECORDINGS"' not in script
    assert '>"$BASE/data/nse_holidays.txt"' not in script
    # The env file is never readable by others, and close times are left to .env.
    assert '(umask 077 && cat >"$ENV_FILE.tmp")' in body and "FULL_DEPTH_SHUTDOWN_TIME" not in body
    # refuse_link stops on a symbolic link.
    helper = script.split("refuse_link() {", 1)[1].split("\n}\n", 1)[0]
    target = tmp_path / "shadow"
    target.write_text("x")
    link = tmp_path / ".env"
    link.symlink_to(target)
    run = lambda path: subprocess.run(
        ["bash", "-c", "refuse_link() {" + helper + '\n}\nrefuse_link "$1"', "_", str(path)],
        capture_output=True,
        text=True,
    )
    refused = run(link)
    assert refused.returncode == 1 and "symbolic link" in refused.stdout
    assert run(target).returncode == 0
    assert subprocess.run(["bash", "-n", str(install)]).returncode == 0


def test_install_sh_api_port_from_env_and_two_clones_on_one_server(tmp_path):
    import subprocess

    install = os.path.join(os.path.dirname(os.path.abspath(__file__)), "install.sh")
    with open(install, encoding="utf-8") as handle:
        script = handle.read()
    # The port reaches the unit, the env file and the status call; the default stays 8787.
    assert "--host $API_HOST --port $API_PORT" in script and "--port 8787" not in script
    assert "DATA_API_PORT=$API_PORT" in script and "${DATA_API_PORT:-8787}" in script
    # Only a recorder started from this clone blocks the install, not the other broker's clone.
    assert '| grep -F "$BASE/" | grep -v install.sh' in script
    block = script.split("# --- API port ---", 1)[1].split("for other in", 1)[0]

    def port(value):
        env = tmp_path / ".env"
        env.write_text("" if value is None else f"DATA_API_PORT={value}\n", encoding="utf-8")
        run = subprocess.run(["bash", "-c", f'set -euo pipefail\nBASE="$1"\n{block}\necho "$API_PORT"', "_", str(tmp_path)],
                             capture_output=True, text=True)
        return run.stdout.strip() if run.returncode == 0 else None

    assert port(None) == "8787"
    assert port("8788") == "8788"
    assert port(' "8790"  # angel') == "8790"
    assert port("8788\r") == "8788"
    for bad in ("80", "08787", "70000", "abc", "8787;rm"):
        assert port(bad) is None, bad


def test_extra_symbols_are_parsed_strictly_and_added_to_nifty200(tmp_path, monkeypatch):
    cache = tmp_path / "nifty200.csv"
    cache.write_text("Company Name,Industry,Symbol,Series,ISIN Code\n" + "".join(f"C,I,S{i},EQ,X\n" for i in range(200)))
    monkeypatch.setenv("EXTRA_SYMBOLS", " forcemot, CHENNPETRO ,WELCORP,NIFTYBEES,forcemot,, M&M ,BAJAJ-AUTO")
    assert recorder_common.extra_symbols() == ["BAJAJ-AUTO", "CHENNPETRO", "FORCEMOT", "M&M", "NIFTYBEES", "WELCORP"]
    both = recorder_common.recording_symbols(cache)
    assert len(both) == 206 and "S0" in both and "NIFTYBEES" in both
    for bad in ("FORCE MOT", "A;rm", "-X", "TOO_LONG_SYMBOL_NAME_XX", "NIFTY/BEES"):
        monkeypatch.setenv("EXTRA_SYMBOLS", bad)
        with pytest.raises(ValueError, match="EXTRA_SYMBOLS"):
            recorder_common.extra_symbols()
    monkeypatch.delenv("EXTRA_SYMBOLS")
    assert recorder_common.extra_symbols() == [] and len(recorder_common.recording_symbols(cache)) == 200


def test_cached_scrip_map_is_refetched_when_an_extra_symbol_is_missing(tmp_path, monkeypatch):
    day = dt.datetime(2026, 12, 30, 11, 30, tzinfo=recorder_common.IST)
    monkeypatch.setattr(recorder_common, "now", lambda: day)
    path = tmp_path / "scrip.db"
    morning = [("1", "INDEX", "NIFTY 50", ""), ("10", "CASH", "SBIN", ""), ("11", "FUT", "SBIN", "2027-01-28")]
    calls = []

    def fetch(today, rows):
        calls.append(today)
        return rows

    recorder_common.load_symbol_maps(path, lambda t: fetch(t, morning))
    assert len(calls) == 1
    recorder_common.load_symbol_maps(path, lambda t: fetch(t, morning), must_have=["SBIN"])
    assert len(calls) == 1  # cache has every wanted symbol
    later = morning + [("20", "CASH", "FORCEMOT", "")]
    _, sym = recorder_common.load_symbol_maps(path, lambda t: fetch(t, later), must_have=["FORCEMOT", "SBIN"])
    assert len(calls) == 2 and sym["FORCEMOT"]["cash"] == "nse_cm:20"
    recorder_common.load_symbol_maps(path, lambda t: fetch(t, later), must_have=["FORCEMOT"])
    assert len(calls) == 2  # the new map was cached


def test_kotak_and_angel_record_extra_symbols(monkeypatch):
    import angel_recorder
    import kotak_recorder

    seen = {}
    monkeypatch.setenv("EXTRA_SYMBOLS", "FORCEMOT,NIFTYBEES")
    monkeypatch.setattr(recorder_common, "load_nifty200_symbols", lambda cache_path=None: ["SBIN"])
    for mod in (kotak_recorder, angel_recorder):
        def fake_load(cache_path, fetch_rows, must_have=(), mod=mod):
            seen[mod.__name__] = list(must_have)
            fetch_rows(None)
            return {}, {}
        monkeypatch.setattr(mod, "load_symbol_maps", fake_load)
        if mod is kotak_recorder:
            monkeypatch.setattr(mod, "_fetch_rows", lambda client, symbols, today: seen.setdefault("k_syms", symbols))
            mod.symbol_maps(None)
        else:
            monkeypatch.setattr(mod, "_fetch_rows", lambda symbols, today: seen.setdefault("a_syms", symbols))
            mod.symbol_maps(None)
    assert seen["kotak_recorder"] == ["FORCEMOT", "NIFTYBEES"] == seen["angel_recorder"]
    assert seen["k_syms"] == ["FORCEMOT", "NIFTYBEES", "SBIN"] == seen["a_syms"]


def test_monitor_report_health_delay_and_pressure(tmp_path):
    import monitor

    t0 = dt.datetime(2026, 12, 30, 11, 0, tzinfo=monitor.IST).timestamp()

    def session(src, delay):
        rec = tmp_path / src / "full_depth_data" / src / "recordings"
        rec.mkdir(parents=True)
        conn = sqlite3.connect(rec / f"{src}_full_2026-12-30.db")
        conn.executescript(data_server.SCHEMA_SQL)
        eid = 0
        for i in range(600):  # one packet a second per symbol for 10 minutes
            for sym in ("WELCORP", "SBIN"):
                eid += 1
                conn.execute("INSERT INTO ticks VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                             (eid, t0 + i + delay, "CASH", sym, 2366.0, 1000 * (i + 1), 0, 2365.9, 2366.1, 0, 2353.0, 2391.9, 2351.8, 5))
        conn.execute("INSERT INTO depth5(event_id,receive_ts,segment,symbol,levels_received,nonzero_bid_levels,"
                     "nonzero_ask_levels,total_buy_qty,total_sell_qty,book_valid) VALUES(?,?,?,?,5,5,5,30541,79450,1)",
                     (eid, t0 + 599, "CASH", "WELCORP"))
        for m in range(10):
            conn.execute("INSERT INTO depth_summary_1m(minute_ts,segment,symbol,first_event_id,last_event_id,packet_count,"
                         "depth_packet_count,invalid_book_count,observed_seconds,open,close,volume_delta,bid_value_top5_time_avg,"
                         "ask_value_top5_time_avg,book_imbalance_time_avg,bid_update_count,ask_update_count,"
                         "bid_cancel_candidate_count,ask_cancel_candidate_count,estimated_buy_aggressor_volume,"
                         "estimated_sell_aggressor_volume,bid_refill_candidate_count,ask_refill_candidate_count,"
                         "liquidity_collapse_count,missing_data_flag) VALUES(?,?,?,1,2,60,60,0,60,2366.1,2366.0,9000,"
                         "180000,1410000,-0.1,1,1,2,3,8600,400,0,0,0,0)", (int(t0) + 60 * m, "CASH", "WELCORP"))
        conn.execute("INSERT INTO summary_publication VALUES(1, ?)", (int(t0) + 60 * 9,))  # minute 9 still open
        conn.execute("INSERT INTO feed_events(ts,event_type,gap_sec) VALUES(?, 'RESTART_GAP', 10)", (t0 + 100,))
        conn.commit()
        conn.close()
        return tmp_path / src

    k, a = session("kotak", 0), session("angel", 45)
    text = monitor.report([k, a], ["WELCORP", "FORCEMOT"], 15, now=t0 + 660)
    assert "kotak: 2 packets/s" in text and "heard 2/2" in text and "'RESTART_GAP': 1" in text
    assert "delay of angel behind kotak: +45s" in text
    assert "kotak 11:00-11:08 (9 min)" in text  # the open minute 11:09 is not used
    assert "buyers 77,400 vs sellers 3,600 = buyer 96%" in text
    assert "buying absorbed: price did not rise" in text and "whole book 2.6x more sell qty" in text
    assert "kotak: not recorded" in text  # FORCEMOT
    assert "trading days" in text


# --- Kotak Neo history ---


class _FakeNeo:
    """historical_data like the Neo SDK: a weekday 1-minute candle at 09:15 and 15:29, daily ones at 00:00."""

    def __init__(self, state):
        self.state = state

    def historical_data(self, neosymbol, interval, from_date, to_date):
        self.state["calls"].append((neosymbol, interval, from_date, to_date))
        start, end = dt.date.fromisoformat(from_date), dt.date.fromisoformat(to_date)
        if start < kh.oldest_day() - dt.timedelta(days=2):
            return {"status": "ERROR", "fault": {"code": 422, "message": "fromDate cannot be older than 5 years"}}
        if neosymbol.endswith("|BAD"):
            return {"status": "ERROR", "fault": {"code": 422, "message": "Invalid neosymbol"}}
        rows, day = [], start
        while day <= end:
            if day.weekday() < 5:
                times = ("00:00",) if interval == "D" else ("09:15", "15:29")
                for hhmm in times:
                    rows.append([f"{day}T{hhmm}:00+0530", 100.0, 101.0, 99.5, 100.5, 1000, 13667775])
            day += dt.timedelta(days=1)
        return {"status": "SUCCESS", "interval": interval, "data": {"candles": rows}}


@pytest.fixture
def kotak_env(tmp_path, monkeypatch):
    state = {"calls": [], "logins": 0}

    def login():
        state["logins"] += 1
        return _FakeNeo(state)

    rows = {
        "nse_cm": [
            {"pSymbolName": "RELIANCE", "pSymbol": "2885", "pGroup": "EQ", "pTrdSymbol": "RELIANCE-EQ"},
            {"pSymbolName": "SBIN", "pSymbol": "3045", "pGroup": "BE", "pTrdSymbol": "SBIN-BE"},
        ],
        "nse_fo": [
            {"pSymbolName": "RELIANCE", "pSymbol": "51234", "pInstType": "FUTSTK", "lExpiryDate": "1798799400",
             "pTrdSymbol": "RELIANCE26DECFUT", "lLotSize": "500"},
            {"pSymbolName": "RELIANCE", "pSymbol": "61234", "pInstType": "OPTSTK", "lExpiryDate": "1798799400"},
        ],
    }
    monkeypatch.setattr(kh, "get_authenticated_client", login)
    monkeypatch.setattr(kh, "_fetch_segment", lambda client, segment: rows[segment])
    hc.STOP.clear()
    monkeypatch.setattr(hc, "sleep", lambda s: None)
    monkeypatch.setattr(hc.RateLimiter, "wait", lambda self: None)
    monkeypatch.setattr(hc, "start_watchdog", lambda: None)
    monkeypatch.setattr(hc, "read_holiday_file", lambda path=None: set())
    return tmp_path, state


def test_history_kotak_errors_times_and_oldest_day():
    assert hc.load_broker("kotak") is kh.KotakHistory
    assert kh.classify(429, "too many request received").__class__ is hc.RateLimited
    assert isinstance(kh.classify(401, "Unauthorized"), hc.SessionExpired)
    assert isinstance(kh.classify(422, "Invalid neosymbol"), hc.PermanentError)
    assert isinstance(kh.classify(None, "Unexpected response format"), hc.TemporaryError)
    assert isinstance(kh.classify(503, "busy"), hc.TemporaryError)
    assert kh.classify(422, "fromDate cannot be older than 5 years") is None
    assert kh.candle_seconds("2026-12-01T09:15:00+0530") == kh.candle_seconds("2026-12-01T09:15:00")
    assert kh.candle_seconds("garbage") is None
    assert kh.oldest_day(dt.date(2026, 12, 31)) == dt.date(2022, 1, 2)
    assert kh.oldest_day(dt.date(2028, 2, 29)) == dt.date(2023, 3, 2)
    assert set(kh.CHUNKS) == set(kh.INTERVALS) and kh.CHUNKS["1m"] == ("days", 30)


def test_history_kotak_master_and_fetch_answers(kotak_env):
    _, state = kotak_env
    broker = kh.KotakHistory()
    master = {i.symbol: i for i in broker.instrument_master()}
    assert master["RELIANCE"].token == "2885" and "SBIN" not in master  # BE series left out
    assert master["NIFTY 50"].kind == "INDEX" and master["NIFTY 50"].token == "Nifty 50"
    future = master["RELIANCE26DECFUT"]
    assert (future.exchange, future.kind, future.group, future.lot_size) == ("NFO", "FUT", "futures", 500)
    assert all(i.kind != "CE" and i.kind != "PE" for i in master.values())
    broker.login()  # reuses the master's login
    assert state["logins"] == 1
    day = dt.date.today() - dt.timedelta(days=7)
    candles = broker.fetch(master["RELIANCE"], "1d", day, day + dt.timedelta(days=6))
    assert candles and all(c[6] == 0 for c in candles)  # the unfilled OI column is not trusted
    assert all(c[0] == hc.ist_seconds(hc.ist_date(c[0])) for c in candles)  # daily: midnight IST
    with pytest.raises(hc.PermanentError):
        broker.fetch(hc.Instrument("NSE", "X", "EQ", "BAD"), "1m", day, day)
    assert broker.fetch(master["RELIANCE"], "1m", dt.date(2010, 1, 4), dt.date(2010, 1, 30)) == []


def test_history_kotak_daily_stamp_of_current_session_is_midnight(kotak_env, monkeypatch):
    broker = kh.KotakHistory()
    broker.client = SimpleNamespace(
        historical_data=lambda **kw: {
            "status": "SUCCESS",
            "data": {"candles": [["2026-12-30T09:15:00+0530", 1, 2, 0.5, 1.5, 10, 99], "junk"]},
        }
    )
    inst = hc.Instrument("NSE", "RELIANCE", "EQ", "2885")
    first, broken = broker.fetch(inst, "1d", dt.date(2026, 12, 30), dt.date(2026, 12, 30))
    assert first[0] == hc.ist_seconds(dt.date(2026, 12, 30)) and first[6] == 0
    assert broken == (None,) * 7
    minute = broker.fetch(inst, "1m", dt.date(2026, 12, 30), dt.date(2026, 12, 30))[0]
    assert minute[0] == hc.ist_seconds(dt.date(2026, 12, 30)) + (9 * 60 + 15) * 60


def test_history_kotak_full_run_stays_inside_five_years_and_30_day_windows(kotak_env):
    tmp_path, state = kotak_env
    args = ["--data-dir", str(tmp_path), "run", "--symbols", "RELIANCE", "--index", "Nifty 50", "--timeframe", "1m"]
    assert kh.main(args) == 0
    minute = [c for c in state["calls"] if c[1] == "1min"]
    daily = [c for c in state["calls"] if c[1] == "D"]
    assert minute and daily and state["logins"] == 1
    span = lambda c: (dt.date.fromisoformat(c[3]) - dt.date.fromisoformat(c[2])).days
    assert max(span(c) for c in minute) <= 29 and max(span(c) for c in daily) <= 178
    assert min(dt.date.fromisoformat(c[2]) for c in state["calls"]) >= kh.oldest_day()
    assert {c[0] for c in state["calls"]} == {"nse_cm|2885", "nse_cm|Nifty 50"}
    c = sqlite3.connect(tmp_path / "kotak" / "kotak_history.db")
    assert c.execute("SELECT COUNT(*) FROM candles WHERE timeframe='1m' AND oi<>0").fetchone()[0] == 0
    calls = len(state["calls"])
    assert kh.main(args) == 0 and len(state["calls"]) == calls  # synced: nothing asked again


# --- Index futures (INDEX_FUTURES) ---


def test_index_futures_setting_accepts_only_nse_index_futures(monkeypatch):
    monkeypatch.setenv("INDEX_FUTURES", " nifty, BANKNIFTY ,,nifty")
    assert recorder_common.index_futures() == ["BANKNIFTY", "NIFTY"]
    monkeypatch.setenv("INDEX_FUTURES", "")
    assert recorder_common.index_futures() == []
    monkeypatch.setenv("INDEX_FUTURES", "NIFTY,SENSEX")
    with pytest.raises(ValueError):
        recorder_common.index_futures()


def test_kotak_rows_add_index_futures_in_fut_segment_without_cash(monkeypatch):
    import kotak_recorder

    today = dt.date(2026, 12, 31)
    jan, feb = dt.datetime(2027, 1, 25, 15, 30, tzinfo=recorder_common.IST), dt.datetime(2027, 2, 23, 15, 30, tzinfo=recorder_common.IST)
    rows = {
        "nse_cm": [{"pSymbolName": "SBIN", "pSymbol": "3045", "pGroup": "EQ"}],
        "nse_fo": [
            {"pSymbolName": "SBIN", "pSymbol": "50001", "pInstType": "FUTSTK", "lExpiryDate": str(int(jan.timestamp()))},
            {"pSymbolName": "NIFTY", "pSymbol": "60001", "pInstType": "FUTIDX", "lExpiryDate": str(int(jan.timestamp()))},
            {"pSymbolName": "NIFTY", "pSymbol": "60002", "pInstType": "FUTIDX", "lExpiryDate": str(int(feb.timestamp()))},
            {"pSymbolName": "BANKNIFTY", "pSymbol": "60003", "pInstType": "FUTIDX", "lExpiryDate": str(int(jan.timestamp()))},
            {"pSymbolName": "NIFTY", "pSymbol": "70001", "pInstType": "OPTIDX", "lExpiryDate": str(int(jan.timestamp()))},
        ],
    }
    monkeypatch.setattr(kotak_recorder, "_fetch_segment", lambda client, seg: rows[seg])
    monkeypatch.setenv("INDEX_FUTURES", "NIFTY")
    out = kotak_recorder._fetch_rows(None, ["SBIN"], today)
    fut = {(r[2], r[0], r[3]) for r in out if r[1] == "FUT"}
    assert fut == {("SBIN", "50001", "2027-01-25"), ("NIFTY", "60001", "2027-01-25")}  # nearest expiry, no BANKNIFTY
    assert [r for r in out if r[1] == "INDEX"] == [("Nifty 50", "INDEX", "NIFTY 50", "")]
    assert not any(r[1] == "CASH" and r[2] == "NIFTY" for r in out)
    token_to_info, symbol_to_tokens = recorder_common.build_maps(out)
    assert symbol_to_tokens["NIFTY"] == {"cash": None, "fut": "nse_fo:60001"}
    monkeypatch.delenv("INDEX_FUTURES")
    assert not any(r[2] == "NIFTY" and r[1] == "FUT" for r in kotak_recorder._fetch_rows(None, ["SBIN"], today))


def test_angel_rows_add_index_futures_and_fall_back_to_the_last_good_master(monkeypatch, tmp_path):
    import angel_recorder

    master = [
        {"token": "3045", "symbol": "SBIN-EQ", "name": "SBIN", "exch_seg": "NSE", "instrumenttype": ""},
        {"token": "3046", "symbol": "SBIN-BE", "name": "SBIN", "exch_seg": "NSE", "instrumenttype": ""},
        {"token": "99926000", "symbol": "Nifty 50", "name": "NIFTY", "exch_seg": "NSE", "instrumenttype": "AMXIDX"},
        {"token": "50001", "symbol": "SBIN27JAN27FUT", "name": "SBIN", "exch_seg": "NFO", "instrumenttype": "FUTSTK", "expiry": "25JAN2027"},
        {"token": "60001", "symbol": "NIFTY27JAN27FUT", "name": "NIFTY", "exch_seg": "NFO", "instrumenttype": "FUTIDX", "expiry": "25JAN2027"},
        {"token": "60002", "symbol": "NIFTY27FEB27FUT", "name": "NIFTY", "exch_seg": "NFO", "instrumenttype": "FUTIDX", "expiry": "23FEB2027"},
        {"token": "70001", "symbol": "NIFTY27JAN2725000CE", "name": "NIFTY", "exch_seg": "NFO", "instrumenttype": "OPTIDX", "expiry": "25JAN2027"},
        {"token": "80001", "symbol": "SBIN", "name": "SBIN", "exch_seg": "BSE", "instrumenttype": ""},
    ]
    copy = tmp_path / "angel_scrip_master.json.gz"
    monkeypatch.setattr(angel_recorder, "SCRIP_FALLBACK", copy)
    monkeypatch.setattr(angel_recorder, "_fetch_scrips", lambda: master)
    monkeypatch.setenv("INDEX_FUTURES", "NIFTY")
    today = dt.date(2026, 12, 31)
    rows = angel_recorder._fetch_rows(["SBIN"], today)
    assert {(r[2], r[0], r[3]) for r in rows if r[1] == "FUT"} == {("SBIN", "50001", "2027-01-25"), ("NIFTY", "60001", "2027-01-25")}
    assert ("3045", "CASH", "SBIN", "") in rows
    kept = {r["token"] for r in json.loads(gzip.decompress(copy.read_bytes()))}
    assert kept == {"3045", "99926000", "50001", "60001", "60002"}  # options, BE and BSE rows are not kept

    def blocked():
        raise ConnectionError("403 Forbidden")

    monkeypatch.setattr(angel_recorder, "_fetch_scrips", blocked)
    assert angel_recorder._fetch_rows(["SBIN"], today) == rows  # the copy gives the same tokens
    old = time.time() - 8 * 86400
    os.utime(copy, (old, old))
    with pytest.raises(RuntimeError, match="days old"):
        angel_recorder._fetch_rows(["SBIN"], today)
    copy.unlink()
    with pytest.raises(RuntimeError, match="no copy"):
        angel_recorder._fetch_rows(["SBIN"], today)


# --- Upstox, Zerodha and ICICI recorders ---


def _feed_for(feed_cls, rows, client=None):
    token_to_info, _ = recorder_common.build_maps(rows)
    q = queue.Queue(maxsize=1000)
    feed = feed_cls(client, token_to_info, q)
    feed.in_market = lambda ts: True
    return feed, q


def _drain(q):
    out = []
    while not q.empty():
        out.append(q.get_nowait())
    return out


def test_daily_session_is_accepted_only_on_the_day_it_was_saved(tmp_path, monkeypatch):
    import daily_session

    path = tmp_path / "s.json"
    with pytest.raises(recorder_common.LoginRejected, match="Log in first"):
        daily_session.load(path, "X", "hint")
    daily_session.save(path, {"access_token": "abc"})
    assert (path.stat().st_mode & 0o777) == 0o600
    assert daily_session.load(path, "X", "hint")["access_token"] == "abc"
    later = recorder_common.now() + dt.timedelta(days=1)
    monkeypatch.setattr(daily_session, "now", lambda: later)
    with pytest.raises(recorder_common.LoginRejected, match="not today"):
        daily_session.load(path, "X", "hint")


def _kite_full(token, ltp, vol, bid=None, ask=None, oi=0):
    head = struct.pack(">IIIIIIIIIII", token, ltp, 5, ltp - 10, vol, 700, 900, ltp - 50, ltp + 50, ltp - 80, ltp - 20)
    tail = struct.pack(">IIIII", 1798700000, oi, oi, oi, 1798700001)
    depth = b""
    for i in range(5):
        depth += struct.pack(">IIHxx", 100 + i, (bid or 0) - i * 5 if bid else 0, 3)
    for i in range(5):
        depth += struct.pack(">IIHxx", 200 + i, (ask or 0) + i * 5 if ask else 0, 4)
    return head + tail + depth


def _kite_frame(*packets):
    out = struct.pack(">H", len(packets))
    for p in packets:
        out += struct.pack(">H", len(p)) + p
    return out


def test_zerodha_packets_become_ticks_with_depth_and_index_ticks():
    import zerodha_recorder as zr

    full = _kite_full(779521, 81050, 123456, bid=81045, ask=81055)
    assert len(full) == 184
    index = struct.pack(">IIIIIIII", 256265, 2530000, 2540000, 2520000, 2525000, 2510000, 100, 1798700000)
    assert zr.split_packets(b"\x00") == []  # heartbeat
    p = zr.parse_packet(full)
    assert (p["token"], p["volume"], p["bids"][0]["price"], p["asks"][0]["orders"]) == (779521, 123456, 81045, 4)
    rows = [("256265", "INDEX", "NIFTY 50", ""), ("779521", "CASH", "SBIN", ""), ("14015746", "FUT", "NIFTY", "2027-01-25")]
    feed, q = _feed_for(zr.FullDepthZerodhaFeed, rows, zr.KiteClient("k", "t"))
    feed._on_binary(_kite_frame(full, index, _kite_full(14015746, 2531000, 50, bid=2530900, ask=2531100, oi=1000)))
    ev = {e["symbol"]: e for e in _drain(q) if e["type"] == "TICK"}
    sbin = ev["SBIN"]
    assert (sbin["ltp"], sbin["cum_vol"], sbin["best_bid"], sbin["best_ask"], sbin["oi"]) == (810.5, 123456, 810.45, 810.55, 0)
    assert sbin["_depth"]["bids"][0]["price"] == 810.45 and sbin["_depth"]["total_sell_qty"] == 900
    assert ev["NIFTY"]["oi"] == 1000 and ev["NIFTY"]["segment"] == "FUT"
    assert ev["NIFTY 50"]["ltp"] == 25300.0 and "_depth" not in ev["NIFTY 50"]
    with pytest.raises(ValueError):
        zr.split_packets(struct.pack(">HH", 1, 184) + full[:100])


def test_zerodha_instruments_login_token_and_request_token_exchange(monkeypatch):
    import zerodha_recorder as zr

    nse = ("instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange\n"
           "256265,1001,NIFTY 50,NIFTY 50,0,,0,0,0,EQ,INDICES,NSE\n779521,3045,SBIN,SBI,0,,0,0.1,1,EQ,NSE,NSE\n")
    nfo = ("instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange\n"
           "1,1,SBIN27JANFUT,SBIN,0,2027-01-25,0,0.1,750,FUT,NFO-FUT,NFO\n2,2,NIFTY27JANFUT,NIFTY,0,2027-01-25,0,0.1,65,FUT,NFO-FUT,NFO\n"
           "3,3,NIFTY27JAN25000CE,NIFTY,0,2027-01-25,25000,0.05,65,CE,NFO-OPT,NFO\n")
    csvs = {"NSE": nse, "NFO": nfo}
    monkeypatch.setattr(zr, "_instruments", lambda client, ex: list(csv.DictReader(io.StringIO(csvs[ex]))))
    monkeypatch.setenv("INDEX_FUTURES", "NIFTY")
    rows = zr._fetch_rows(None, ["SBIN", "MISSING"], dt.date(2026, 12, 31))
    assert set(rows) == {("256265", "INDEX", "NIFTY 50", ""), ("779521", "CASH", "SBIN", ""),
                         ("1", "FUT", "SBIN", "2027-01-25"), ("2", "FUT", "NIFTY", "2027-01-25")}
    assert zr.request_token_from("https://127.0.0.1/?action=login&status=success&request_token=abc123") == "abc123"
    assert zr.request_token_from(" abc123 ") == "abc123"
    seen = {}

    class R:
        status_code = 200
        headers = {"content-type": "application/json"}

        def json(self):
            return {"data": {"access_token": "AT"}}

    monkeypatch.setattr(zr.requests, "post", lambda url, data, headers, timeout: seen.update(data) or R())
    assert zr.exchange_request_token("key", "secret", "rt") == "AT"
    assert seen["checksum"] == hashlib.sha256(b"keyrtsecret").hexdigest()


def _pb_varint(n):
    out = b""
    while True:
        b = n & 0x7F
        n >>= 7
        out += bytes([b | (0x80 if n else 0)])
        if not n:
            return out


def _pb(num, value):
    if isinstance(value, float):
        return _pb_varint(num << 3 | 1) + struct.pack("<d", value)
    if isinstance(value, int):
        return _pb_varint(num << 3) + _pb_varint(value)
    value = value.encode() if isinstance(value, str) else value
    return _pb_varint(num << 3 | 2) + _pb_varint(len(value)) + value


def test_upstox_protobuf_feed_becomes_ticks_with_depth():
    import upstox_recorder as ur

    ltpc = _pb(1, 810.5) + _pb(2, 1798700000123) + _pb(3, 7) + _pb(4, 800.0)
    quotes = b"".join(_pb(1, _pb(1, 100 + i) + _pb(2, 810.45 - i * 0.05) + _pb(3, 200 + i) + _pb(4, 810.55 + i * 0.05)) for i in range(5))
    ohlc = _pb(1, _pb(1, "1d") + _pb(2, 805.0) + _pb(3, 815.0) + _pb(4, 799.0) + _pb(5, 810.5)) + _pb(1, _pb(1, "I1") + _pb(3, 999.0))
    market = _pb(1, ltpc) + _pb(2, quotes) + _pb(4, ohlc) + _pb(5, 808.0) + _pb(6, 123456) + _pb(7, 0.0) + _pb(9, 700.0) + _pb(10, 900.0)
    fut = _pb(1, _pb(1, 2531.0) + _pb(4, 2500.0)) + _pb(2, quotes) + _pb(6, 50) + _pb(7, 1000.0)
    index = _pb(1, _pb(1, 25300.0) + _pb(4, 25100.0)) + _pb(2, ohlc)
    entry = lambda k, feed: _pb(2, _pb(1, k) + _pb(2, feed))  # noqa: E731
    msg = _pb(1, 1) + entry("NSE_EQ|INE062A01020", _pb(2, _pb(1, market))) + entry("NSE_FO|54749", _pb(2, _pb(1, fut))) \
        + entry("NSE_INDEX|Nifty 50", _pb(2, _pb(2, index))) + entry("NSE_EQ|UNKNOWN", _pb(2, _pb(1, market))) + _pb(3, 1798700000999)
    parsed = ur.parse_feed_response(msg)
    assert parsed["type"] == 1 and parsed["feeds"]["NSE_EQ|INE062A01020"]["vtt"] == 123456
    rows = [("NSE_INDEX|Nifty 50", "INDEX", "NIFTY 50", ""), ("NSE_EQ|INE062A01020", "CASH", "SBIN", ""),
            ("NSE_FO|54749", "FUT", "NIFTY", "2027-01-25")]
    feed, q = _feed_for(ur.FullDepthUpstoxFeed, rows)
    feed._on_binary(msg)
    ev = {e["symbol"]: e for e in _drain(q) if e["type"] == "TICK"}
    sbin = ev["SBIN"]
    assert (sbin["ltp"], sbin["cum_vol"], sbin["atp"], sbin["best_bid"], sbin["best_ask"]) == (810.5, 123456, 808.0, 810.45, 810.55)
    assert (sbin["day_high"], sbin["day_low"], sbin["prev_close"], sbin["last_traded_qty"]) == (815.0, 799.0, 800.0, 7)
    assert sbin["_depth"]["asks"][0]["qty"] == 200 and sbin["_depth"]["total_buy_qty"] == 700
    assert ev["NIFTY"]["oi"] == 1000 and ev["NIFTY 50"]["ltp"] == 25300.0
    feed._on_binary(_pb(1, 2))  # market_info: ignored
    assert _drain(q) == []
    with pytest.raises(ValueError):
        ur.parse_feed_response(b"\x12\xff")


def test_upstox_rows_from_the_instrument_list(monkeypatch):
    import upstox_recorder as ur

    exp = int(dt.datetime(2027, 1, 25, 15, 29, tzinfo=recorder_common.IST).timestamp() * 1000)
    rows = [
        {"segment": "NSE_EQ", "instrument_type": "EQ", "trading_symbol": "SBIN", "instrument_key": "NSE_EQ|INE062A01020"},
        {"segment": "NSE_FO", "instrument_type": "FUT", "underlying_symbol": "SBIN", "instrument_key": "NSE_FO|55127", "expiry": exp},
        {"segment": "NSE_FO", "instrument_type": "FUT", "underlying_symbol": "NIFTY", "instrument_key": "NSE_FO|54749", "expiry": exp},
        {"segment": "NSE_FO", "instrument_type": "CE", "underlying_symbol": "NIFTY", "instrument_key": "NSE_FO|1", "expiry": exp},
    ]
    monkeypatch.setattr(ur, "_instruments", lambda: rows)
    monkeypatch.setenv("INDEX_FUTURES", "NIFTY")
    out = ur._fetch_rows(["SBIN"], dt.date(2026, 12, 31))
    assert set(out) == {("NSE_INDEX|Nifty 50", "INDEX", "NIFTY 50", ""), ("NSE_EQ|INE062A01020", "CASH", "SBIN", ""),
                        ("NSE_FO|55127", "FUT", "SBIN", "2027-01-25"), ("NSE_FO|54749", "FUT", "NIFTY", "2027-01-25")}


class _FakeSocket:
    def __init__(self):
        self.sent = []

    def send(self, data, opcode=None):
        self.sent.append(data)


def test_icici_socketio_handshake_joins_and_quote_then_depth_ticks(monkeypatch):
    import icici_recorder as ir

    monkeypatch.setattr(ir.time, "sleep", lambda s: None)
    rows = [("3045", "CASH", "SBIN", ""), ("55127", "FUT", "SBIN", "2027-01-25")]
    feed, q = _feed_for(ir.FullDepthICICIFeed, rows, ir.BreezeClient("k", "U1", "S1"))
    ws = _FakeSocket()
    feed._subscribe(ws)
    feed._on_text('0{"sid":"x","pingInterval":25000,"pingTimeout":20000}')
    assert ws.sent[-1] == '40{"user": "U1", "token": "S1"}'
    feed._on_text('40{"sid":"y"}')
    joined = [t for s in ws.sent if s.startswith("42") for t in json.loads(s[2:])[1]]
    assert sorted(joined) == ["4.1!3045", "4.1!55127", "4.2!3045", "4.2!55127"] and feed._opened.is_set()
    feed._on_text("2")
    assert ws.sent[-1] == "3"
    quote = ["4.1!3045", 805.0, 810.5, 815.0, 799.0, 1.2, 810.45, 100, 810.55, 200, 7, 808.0, 123456, 700, 900, 1e8, "", 729.5, 891.55, 1798700000, 800.0]
    feed._on_text("42" + json.dumps(["stock", quote]))
    depth = ["4.2!3045", 1798700001, [[810.45 - i * 0.05, 100 + i, 3, "", 810.55 + i * 0.05, 200 + i, 4, ""] for i in range(5)]]
    feed._on_text("42" + json.dumps(["stock", depth]))
    fo = ["4.1!55127", 805.0, 811.0, 815.0, 799.0, 1.2, 810.9, 75, 811.1, 75, 75, 810.0, 5000, 40, 30000, 750, 20000, 1e7, "", 729.5, 891.55, 1798700000, 801.0]
    feed._on_text("42" + json.dumps(["stock", fo]))
    ticks = [e for e in _drain(q) if e["type"] == "TICK"]
    assert [t["segment"] for t in ticks] == ["CASH", "CASH", "FUT"]
    first, second, fut = ticks
    assert (first["ltp"], first["cum_vol"], first["upper_circuit"], first["prev_close"]) == (810.5, 123456, 891.55, 800.0)
    assert "_depth" not in first and second["_depth"]["bids"][0]["orders"] == 3
    assert (second["ltp"], second["cum_vol"], second["best_ask"]) == (810.5, 123456, 810.55)  # quote values carried
    assert (fut["oi"], fut["cum_vol"]) == (5000, 30000)


def test_icici_rows_use_exchange_symbols_index_future_aliases_and_no_index(monkeypatch):
    import icici_recorder as ir

    master = {
        "NSEScripMaster.txt": [["3045", "STABAN", "EQ", "STATE BANK", "SBIN"],
                               ["9999", "OTHER", "BE", "X", "SBIN"]],
        "FONSEScripMaster.txt": [["55127", "FUTSTK", "STABAN", "FUTURE", "25-Jan-2027", "0", "XX", "SBIN"],
                                 ["54749", "FUTIDX", "NIFTY", "FUTURE", "25-Jan-2027", "0", "XX", "NIFTY 50"],
                                 ["54746", "FUTIDX", "CNXBAN", "FUTURE", "25-Jan-2027", "0", "XX", "NIFTY BANK"],
                                 ["3045", "FUTSTK", "CLASH", "FUTURE", "25-Jan-2027", "0", "XX", "CLASH"],
                                 ["1", "OPTIDX", "NIFTY", "OPTION", "25-Jan-2027", "25000", "CE", "NIFTY 50"]],
    }
    monkeypatch.setattr(ir, "_master", lambda: master)
    monkeypatch.setenv("INDEX_FUTURES", "NIFTY")
    out = ir._fetch_rows(["SBIN", "CLASH"], dt.date(2026, 12, 31))
    assert set(out) == {("3045", "CASH", "SBIN", ""), ("55127", "FUT", "SBIN", "2027-01-25"), ("54749", "FUT", "NIFTY", "2027-01-25")}
    assert ir.api_session_from("https://x.example/cb?apisession=12345") == "12345"


# --- India VIX (EXTRA_INDICES) and index options (OPTION_STRIKES) ---


def test_extra_indices_and_option_strikes_settings(monkeypatch):
    monkeypatch.setenv("EXTRA_INDICES", " India VIX ,, india  vix,Nifty Bank")
    assert recorder_common.extra_indices() == ["India VIX", "Nifty Bank"]
    monkeypatch.setenv("EXTRA_INDICES", "VIX;DROP TABLE")
    with pytest.raises(ValueError):
        recorder_common.extra_indices()
    monkeypatch.delenv("EXTRA_INDICES")
    assert recorder_common.extra_indices() == []
    monkeypatch.setenv("OPTION_STRIKES", "nifty:5, BANKNIFTY:3,")
    assert recorder_common.option_strikes() == {"NIFTY": 5, "BANKNIFTY": 3}
    for bad in ("SBIN:5", "NIFTY", "NIFTY:x", "NIFTY:21"):
        monkeypatch.setenv("OPTION_STRIKES", bad)
        with pytest.raises(ValueError):
            recorder_common.option_strikes()
    monkeypatch.delenv("OPTION_STRIKES")
    assert recorder_common.option_strikes() == {}


def test_atm_window_takes_the_nearest_strike_and_n_each_side():
    ks = [25000 + 50 * i for i in range(40)]
    assert recorder_common.atm_window(ks, 25312, 2) == [25200, 25250, 25300, 25350, 25400]
    assert recorder_common.atm_window(ks, 25325, 0) == [25300]  # a tie goes to the lower strike
    assert recorder_common.atm_window(ks, 10, 2) == [25000, 25050, 25100]  # clipped at the edge
    assert recorder_common.atm_window([], 25000, 5) == []


def _kotak_option_master(today):
    ist = recorder_common.IST
    near = int(dt.datetime(2027, 1, 5, 15, 30, tzinfo=ist).timestamp())
    far = int(dt.datetime(2027, 1, 12, 15, 30, tzinfo=ist).timestamp())
    old = int(dt.datetime(2026, 12, 29, 15, 30, tzinfo=ist).timestamp())
    rows = [{"pSymbolName": "NIFTY", "pSymbol": "60001", "pInstType": "FUTIDX", "lExpiryDate": str(near)}]
    tok = 70000
    for exp in (old, near, far):
        for k in range(25000, 26001, 50):
            for typ in ("CE", "PE"):
                tok += 1
                rows.append({"pSymbolName": "NIFTY", "pSymbol": str(tok), "pInstType": "OPTIDX", "pOptionType": typ,
                             "lExpiryDate": str(exp), "dStrikePrice;": str(k * 100)})
    rows.append({"pSymbolName": "NIFTY", "pSymbol": "1", "pInstType": "OPTIDX", "pOptionType": "CE",
                 "lExpiryDate": str(near), "dStrikePrice;": "bad"})
    rows.append({"pSymbolName": "SBIN", "pSymbol": "2", "pInstType": "OPTSTK", "pOptionType": "CE",
                 "lExpiryDate": str(near), "dStrikePrice;": "80000"})
    return rows


def test_kotak_option_rows_pick_nearest_expiry_around_previous_close():
    import kotak_recorder

    today = dt.date(2027, 1, 4)
    fo = _kotak_option_master(today)
    out = kotak_recorder._option_rows(fo, {"NIFTY": 2}, today, reference=lambda und, day: 25512.4)
    assert [r[2] for r in out] == [f"NIFTY {k} {t}" for k in (25400, 25450, 25500, 25550, 25600) for t in ("CE", "PE")]
    assert {r[1] for r in out} == {"OPT"} and {r[3] for r in out} == {"2027-01-05"}  # expired 29-12 skipped
    assert len({r[0] for r in out}) == 10
    assert kotak_recorder._option_rows(fo, {"NIFTY": 2}, today, reference=lambda und, day: None) == []
    assert kotak_recorder._option_rows(fo, {"BANKNIFTY": 2}, today, reference=lambda und, day: 50000) == []
    token_to_info, symbol_to_tokens = recorder_common.build_maps(out)
    key = symbol_to_tokens["NIFTY 25500 CE"]["fut"]
    assert key.startswith("nse_fo:") and token_to_info[key]["segment"] == "OPT"


def test_kotak_rows_add_india_vix_and_options_and_survive_an_option_failure(monkeypatch, tmp_path):
    import kotak_recorder

    today = dt.date(2027, 1, 4)
    fo = _kotak_option_master(today)
    calls = []

    def segment(client, seg):
        calls.append(seg)
        return [{"pSymbolName": "SBIN", "pSymbol": "3045", "pGroup": "EQ"}] if seg == "nse_cm" else fo

    monkeypatch.setattr(kotak_recorder, "_fetch_segment", segment)
    monkeypatch.setenv("INDEX_FUTURES", "NIFTY")
    monkeypatch.setenv("EXTRA_INDICES", "India VIX,Nifty 50")
    monkeypatch.setenv("OPTION_STRIKES", "NIFTY:1")
    db = tmp_path / "eod.db"
    c = sqlite3.connect(db)
    c.execute("CREATE TABLE fo_futures (trade_date TEXT, symbol TEXT, inst_type TEXT, underlying_close REAL, near_close REAL)")
    c.executemany("INSERT INTO fo_futures VALUES (?,?,?,?,?)", [
        ("2026-12-31", "NIFTY", "IDF", 25610.0, 25700.0),
        ("2027-01-01", "NIFTY", "IDF", None, 25455.0),  # no underlying close: the future's close is used
        ("2027-01-04", "NIFTY", "IDF", 26000.0, 26000.0),  # today: not known before the open
        ("2027-01-01", "NIFTY", "STF", 1.0, 1.0),
    ])
    c.commit()
    c.close()
    monkeypatch.setenv("EOD_DB_PATH", str(db))
    assert kotak_recorder.reference_price("NIFTY", today) == 25455.0
    assert kotak_recorder.reference_price("BANKNIFTY", today) is None
    out = kotak_recorder._fetch_rows(None, ["SBIN"], today)
    assert calls == ["nse_cm", "nse_fo"]  # the F&O master is downloaded once for futures and options
    assert [r for r in out if r[1] == "INDEX"] == [("Nifty 50", "INDEX", "NIFTY 50", ""), ("India VIX", "INDEX", "INDIA VIX", "")]
    assert [r[2] for r in out if r[1] == "OPT"] == ["NIFTY 25400 CE", "NIFTY 25400 PE", "NIFTY 25450 CE",
                                                    "NIFTY 25450 PE", "NIFTY 25500 CE", "NIFTY 25500 PE"]
    assert ("60001", "FUT", "NIFTY", "2027-01-05") in out

    def broken(*a, **k):
        raise RuntimeError("bad master")

    monkeypatch.setattr(kotak_recorder, "_option_rows", broken)
    rest = kotak_recorder._fetch_rows(None, ["SBIN"], today)
    assert not any(r[1] == "OPT" for r in rest) and {r[1] for r in rest} == {"INDEX", "CASH", "FUT"}
    monkeypatch.setenv("EOD_DB_PATH", str(tmp_path / "missing.db"))
    assert kotak_recorder.reference_price("NIFTY", today) is None


# --- NSE EOD extras (eod_loader.sync_extras) ---


class _FakeResponse:
    def __init__(self, status=200, content=b"", payload=None):
        self.status_code, self.content, self._payload = status, content, payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self._payload


def _zip_bytes(name, text):
    buf = io.BytesIO()
    import zipfile

    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, text)
    return buf.getvalue()


_UDIFF_HEAD = ("TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,XpryDt,FininstrmActlXpryDt,StrkPric,OptnTp,"
               "FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,LastPric,PrvsClsgPric,UndrlygPric,SttlmPric,OpnIntrst,ChngInOpnIntrst,"
               "TtlTradgVol,TtlTrfVal,TtlNbOfTxsExctd,SsnId,NewBrdLotQty,Rmks,Rsvd1,Rsvd2,Rsvd3,Rsvd4")


def _udiff_option(day, sym, kind, exp, k, typ, close, spot, oi, vol):
    return (f"{day},{day},FO,NSE,{kind},1,,{sym},,{exp},{exp},{k},{typ},X,{close},{close},{close},{close},{close},{close},"
            f"{spot},{close},{oi},0,{vol},1,1,F1,75,,,,,")


def _extras_fixture(day="2027-01-01"):
    d = dt.date.fromisoformat(day)
    dmy = d.strftime("%d%m%Y")
    mon = d.strftime("%d-%b-%Y").upper()
    bhav = [_UDIFF_HEAD, f"{day},{day},FO,NSE,IDF,1,,NIFTY,,2027-01-25,2027-01-25,,,X,1,1,1,25300,1,1,25275.5,1,10,0,1,1,1,F1,75,,,,,"]
    for k in (25200, 25300, 25400):
        for typ in ("CE", "PE"):
            from eod_loader import bs_price

            years = (dt.date(2027, 1, 5) - d).days / 365
            price = round(bs_price(25275.5, k, years, 0.11, 0.065, typ == "CE"), 2)
            bhav.append(_udiff_option(day, "NIFTY", "IDO", "2027-01-05", k, typ, price, 25275.5, 1000 if typ == "PE" else 2000, 50))
    bhav.append(_udiff_option(day, "NIFTY", "IDO", "2027-01-12", 25300, "CE", 200, 25275.5, 0, 0))  # untraded, no OI
    bhav.append(_udiff_option(day, "SBIN", "STO", "2027-01-25", 800, "CE", 12, 805, 500, 0))
    part = lambda kind: (f'""Participant wise {kind} in Equity Derivatives as on {d:%b %d, %Y}"",,,\r\n'
                         "Client Type,Future Index Long,Future Index Short,Future Stock Long,Future Stock Short       ,"
                         "Option Index Call Long,Option Index Put Long,Option Index Call Short,Option Index Put Short,"
                         "Option Stock Call Long,Option Stock Put Long,Option Stock Call Short,Option Stock Put Short,"
                         "Total Long Contracts      ,Total Short Contracts\r\n"
                         + "".join(f"{c}," + ",".join(str(i + 1) for i in range(14)) + "\r\n" for c in ("Client", "DII", "FII", "Pro", "TOTAL")))
    return {
        "fo_secban.csv": "Securities in Ban For Trade Date 04-JAN-2027:\n1,SAIL\n2,M&M\n",
        f"combineoi_{dmy}.zip": _zip_bytes(f"combineoi_{dmy}.csv",
            "Date, ISIN, Scrip Name, NSE Symbol, MWPL, Open Interest, Future Equivalent Open Interest, Limit for Next Day\n"
            f"{mon},INE114A01011,SAIL LTD,SAIL,1000,960,955.5,No Fresh Positions\n{mon},INE1,ABB INDIA,ABB,1000,200,150,800\n"),
        f"fao_participant_oi_{dmy}.csv": part("Open Interest (no. of contracts)"),
        f"fao_participant_vol_{dmy}.csv": part("Trading Volume (no. of contracts)"),
        "bulk.csv": ("Date,Symbol,Security Name,Client Name,Buy/Sell,Quantity Traded,Trade Price / Wght. Avg. Price,Remarks\n"
                     f"{mon},ADROITIND,Adroit,PLUTUS,BUY,293319,172.41,-\n{mon},ADROITIND,Adroit,PLUTUS,BUY,293319,172.41,-\n"),
        "block.csv": "Date,Symbol,Security Name,Client Name,Buy/Sell,Quantity Traded,Trade Price / Wght. Avg. Price\n",
        "ind_nifty200list.csv": "Company Name,Industry,Symbol,Series,ISIN Code\n"
                                + "".join(f"Co {i},{'Financial Services' if i % 2 else 'Capital Goods'},SYM{i},EQ,INE{i}\n" for i in range(12)),
        f"BhavCopy_NSE_FO_0_0_0_{d:%Y%m%d}_F_0000.csv.zip": _zip_bytes("fo.csv", "\n".join(bhav) + "\n"),
    }


def _extras_env(monkeypatch, tmp_path, files, fii=None, daily_files=False):
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    monkeypatch.setattr(eod_loader.time, "sleep", lambda s: None)
    seen = []

    def fake_get(url):
        seen.append(url)
        body = files.get(url.rsplit("/", 1)[-1])
        if body is None:
            return _FakeResponse(404)
        return _FakeResponse(200, body if isinstance(body, bytes) else body.encode())

    class Session:
        headers: dict = {}

        def __init__(self):
            self.headers = {}

        def get(self, url, timeout=None):
            if fii is None:
                return _FakeResponse(503)
            return _FakeResponse(200, b"", fii)

    monkeypatch.setattr(eod_loader, "get", fake_get)
    monkeypatch.setattr(eod_loader.requests, "Session", Session)
    if not daily_files:  # the daily-file tests below cover these
        monkeypatch.setattr(eod_loader, "DAILY_FILES", ())
        monkeypatch.setattr(eod_loader, "sync_corp_calendar", lambda conn, today: None)
        monkeypatch.setattr(eod_loader, "sync_shareholding", lambda conn, today: None)
    conn = eod_loader.connect()
    conn.execute("INSERT INTO fo_sessions VALUES('2027-01-01',1,1,1,1)")
    conn.commit()
    conn.close()
    return eod_loader, seen


def test_implied_vol_recovers_the_black_scholes_volatility_and_rejects_impossible_prices():
    from eod_loader import bs_price, implied_vol

    for call in (True, False):
        for k in (24000, 25300, 26500):
            p = bs_price(25275.5, k, 4 / 365, 0.12, 0.065, call)
            if p > 0.05:
                assert abs(implied_vol(p, 25275.5, k, 4 / 365, call) - 0.12) < 1e-4
    assert implied_vol(1.0, 25275.5, 24000, 4 / 365, True) is None  # below intrinsic
    assert implied_vol(30000, 25275.5, 24000, 4 / 365, True) is None  # above the spot
    assert implied_vol(10.0, 25275.5, 25300, 0, True) is None  # expiry day
    assert implied_vol(None, 25275.5, 25300, 0.1, True) is None


def test_eod_extras_fill_every_table_and_are_idempotent(monkeypatch, tmp_path):
    files = _extras_fixture()
    fii = [{"buyValue": "9280.52", "category": "DII", "date": "01-Jan-2027", "netValue": "-1215.61", "sellValue": "10496.13"},
           {"buyValue": "1312.25", "category": "FII/FPI", "date": "01-Jan-2027", "netValue": "-683.65", "sellValue": "1995.9"}]
    ex, seen = _extras_env(monkeypatch, tmp_path, files, fii)
    monkeypatch.setattr(ex, "OPTIONS", "all")
    assert ex.sync_extras(5) == []
    c = sqlite3.connect(tmp_path / "eod.db")
    q = lambda sql: c.execute(sql).fetchall()
    assert q("SELECT * FROM fo_ban") == [("2027-01-04", "M&M"), ("2027-01-04", "SAIL")]
    assert q("SELECT symbol, used_pct, next_day_limit, no_fresh FROM fo_mwpl ORDER BY symbol") == [("ABB", 15.0, 800, 0), ("SAIL", 95.55, None, 1)]
    assert q("SELECT kind, COUNT(*), SUM(total_short) FROM fo_participant GROUP BY kind") == [("oi", 5, 70), ("vol", 5, 70)]
    assert q("SELECT category, net_cr FROM fii_dii ORDER BY category") == [("DII", -1215.61), ("FII/FPI", -683.65)]
    assert q("SELECT kind, seq, symbol, qty, remarks FROM deals") == [("bulk", 0, "ADROITIND", 293319, None), ("bulk", 1, "ADROITIND", 293319, None)]
    assert q("SELECT COUNT(*), COUNT(DISTINCT industry) FROM index_constituents") == [(12, 2)]
    # The untraded option without OI is not stored, the futures row is not an option, SBIN has OI but no IV.
    assert q("SELECT COUNT(*) FROM fo_options") == [(7,)]
    assert q("SELECT iv FROM fo_options WHERE symbol='SBIN'") == [(None,)]
    ivs = [r[0] for r in q("SELECT iv FROM fo_options WHERE symbol='NIFTY'")]
    assert all(abs(v - 0.11) < 1e-3 for v in ivs)
    near = q("SELECT call_oi, put_oi, pcr_oi, atm_strike, ROUND(atm_iv, 3) FROM fo_pcr WHERE symbol='NIFTY' AND expiry='2027-01-05'")
    assert near == [(6000, 3000, 0.5, 25300.0, 0.11)]
    total = q("SELECT call_oi, put_oi, atm_strike FROM fo_pcr WHERE symbol='NIFTY' AND expiry=''")
    assert total == [(6000, 3000, 25300.0)]
    calls = len(seen)
    assert ex.sync_extras(5) == []  # dated files are not asked again; latest-day files are re-read and replaced
    assert len(seen) == calls + 4 and q("SELECT COUNT(*) FROM deals") == [(2,)] and q("SELECT COUNT(*) FROM fo_options") == [(7,)]
    c.close()


def test_eod_extras_one_failure_never_stops_the_others_and_404_is_retried(monkeypatch, tmp_path):
    files = _extras_fixture()
    files["fo_secban.csv"] = "garbage without a date\n"
    del files["combineoi_01012027.zip"]
    ex, seen = _extras_env(monkeypatch, tmp_path, files, fii=None)
    monkeypatch.setattr(ex, "OPTIONS", "index")
    failures = ex.sync_extras(5)
    assert [f.split(":")[0] for f in failures] == ["F&O ban", "FII/DII"]
    c = sqlite3.connect(tmp_path / "eod.db")
    assert c.execute("SELECT COUNT(*) FROM deals").fetchone() == (2,)
    assert c.execute("SELECT COUNT(*) FROM fo_options WHERE inst_type='STO'").fetchone() == (0,)
    assert c.execute("SELECT dataset FROM extras_sessions WHERE dataset LIKE 'fo_%' ORDER BY 1").fetchall() == [("fo_options",), ("fo_participant",)]
    files["combineoi_01012027.zip"] = _extras_fixture()["combineoi_01012027.zip"]
    ex.sync_extras(5)
    assert c.execute("SELECT COUNT(*) FROM fo_mwpl").fetchone() == (2,)  # published later: filled on the next run
    c.close()


def test_eod_loader_runs_extras_even_when_its_sync_fails(monkeypatch):
    ran = []
    monkeypatch.setattr(eod_loader, "sync", lambda n: (_ for _ in ()).throw(RuntimeError("bhavcopy missing")))
    monkeypatch.setattr(eod_loader, "sync_extras", lambda n=None: ran.append(1) or ["x"])
    monkeypatch.setattr(sys, "argv", ["eod_loader.py", "--no-calendar"])
    with pytest.raises(RuntimeError):
        eod_loader.main()
    assert ran == [1]
    monkeypatch.setattr(eod_loader, "sync", lambda n: 21)
    monkeypatch.setenv("EOD_EXTRAS", "0")
    eod_loader.main()
    assert ran == [1]


def test_option_day_without_underlying_prices_is_stored_and_asked_again(monkeypatch, tmp_path):
    files = _extras_fixture()
    good = files["BhavCopy_NSE_FO_0_0_0_20270101_F_0000.csv.zip"]
    import zipfile

    text = zipfile.ZipFile(io.BytesIO(good)).read("fo.csv").decode().replace(",25275.5,", ",,").replace(",805,", ",,")
    files["BhavCopy_NSE_FO_0_0_0_20270101_F_0000.csv.zip"] = _zip_bytes("fo.csv", text)
    ex, seen = _extras_env(monkeypatch, tmp_path, files, fii=[])
    monkeypatch.setattr(ex, "OPTIONS", "all")
    ex.sync_extras(5)
    c = sqlite3.connect(tmp_path / "eod.db")
    assert c.execute("SELECT COUNT(*), COUNT(iv) FROM fo_options").fetchone() == (7, 0)
    assert c.execute("SELECT COUNT(*) FROM extras_sessions WHERE dataset='fo_options'").fetchone() == (0,)
    files["BhavCopy_NSE_FO_0_0_0_20270101_F_0000.csv.zip"] = good
    ex.sync_extras(5)
    assert c.execute("SELECT COUNT(*), COUNT(iv) FROM fo_options").fetchone() == (7, 6)
    assert c.execute("SELECT COUNT(*) FROM extras_sessions WHERE dataset='fo_options'").fetchone() == (1,)
    c.close()


def test_kotak_reference_price_prefers_the_newest_index_close(monkeypatch, tmp_path):
    import kotak_recorder

    db = tmp_path / "eod.db"
    c = sqlite3.connect(db)
    c.execute("CREATE TABLE fo_futures (trade_date TEXT, symbol TEXT, inst_type TEXT, underlying_close REAL, near_close REAL)")
    c.execute("CREATE TABLE fo_pcr (trade_date TEXT, symbol TEXT, expiry TEXT, underlying REAL)")
    c.executemany("INSERT INTO fo_futures VALUES (?,?,?,?,?)", [
        ("2027-01-01", "NIFTY", "IDF", None, 25388.3), ("2026-12-31", "NIFTY", "IDF", 25309.9, 25369.0)])
    c.execute("INSERT INTO fo_pcr VALUES ('2027-01-01','NIFTY','',25275.5)")
    c.commit()
    monkeypatch.setenv("EOD_DB_PATH", str(db))
    today = dt.date(2027, 1, 4)
    assert kotak_recorder.reference_price("NIFTY", today) == 25275.5  # option file's index close
    c.execute("DELETE FROM fo_pcr")
    c.commit()
    assert kotak_recorder.reference_price("NIFTY", today) == 25388.3  # 01-01 future beats the older 31-12 index
    c.execute("DROP TABLE fo_pcr")
    c.commit()
    c.close()
    assert kotak_recorder.reference_price("NIFTY", today) == 25388.3  # no extras tables yet


# --- Kotak pre-open (kotak_preopen.py) ---


def test_kotak_preopen_keeps_changed_packets_in_window_and_snapshots(monkeypatch, tmp_path):
    import kotak_preopen as kp

    info = {"nse_cm:1": {"segment": "CASH", "symbol": "SBIN", "token": "1"}}
    feed = kp.PreopenFeed.__new__(kp.PreopenFeed)
    feed.token_to_info, feed.tick_queue = info, queue.Queue()
    feed._window = (1000.0, 2000.0)
    feed._last_sig, feed._last_store, feed.last_tick_ts = {}, {}, 0
    feed._resolve = lambda m: "nse_cm:1"
    feed._stop = threading.Event()
    clock = {"t": 999.0}
    monkeypatch.setattr(kp.time, "time", lambda: clock["t"])

    def msg(ltp, buy):
        return SimpleNamespace(type="scrip", last_traded_price=ltp, close_price=800, volume_traded_today=5_000_000,
                               total_buy_quantity=buy, total_sell_quantity=900, last_update_time=1,
                               buy=[SimpleNamespace(price=ltp, quantity=buy, orders=3)], sell=[],
                               model_dump=lambda: {"ltp": ltp})

    feed._on_message(msg(805, 100))  # before the window
    for t, ltp, buy in ((1000.0, 805, 100), (1000.2, 805, 100), (1000.5, 806, 120), (1001.6, 807, 150)):
        clock["t"] = t
        feed._on_message(msg(ltp, buy))
    clock["t"] = 2001.0
    feed._on_message(msg(900, 1))  # after the window
    evs = []
    while not feed.tick_queue.empty():
        evs.append(feed.tick_queue.get_nowait())
    assert [(e["ts"], e["store"]) for e in evs] == [(1000.0, True), (1000.5, False), (1001.6, True)]  # dup dropped, 1 s gap
    import preopen_common

    w = preopen_common.PreopenWriter(tmp_path / "p.db", info)
    for e in evs:
        w.add(e)
    assert w.snapshot("order_entry") == 1
    w.add({"type": "RECONNECT", "ts": 1500.0, "gap_sec": 2.5})
    w.close()
    c = sqlite3.connect(tmp_path / "p.db")
    assert c.execute("SELECT COUNT(*), MAX(ltp) FROM packets").fetchone() == (2, 807.0)
    snap = c.execute("SELECT ltp, total_buy_qty, total_sell_qty, book FROM snapshots WHERE name='order_entry'").fetchone()
    assert snap[:3] == (807.0, 150, 900) and json.loads(snap[3])["bids"] == [[807.0, 150, 3]]
    raw = c.execute("SELECT raw FROM packets ORDER BY ts LIMIT 1").fetchone()[0]
    assert json.loads(zlib.decompress(raw)) == {"ltp": 805}
    assert c.execute("SELECT kind, detail FROM events").fetchall() == [("RECONNECT", '{"gap_sec": 2.5}')]
    c.close()


# --- More NSE daily files (SLB, short selling, surveillance, 52-week, bands, P/E, MTF, calendar, pledge) ---


def test_daily_nse_file_parsers():
    day = dt.date(2027, 1, 1)
    slb = ("ACUTAAS CHEMICALS LIMITED     ,ACUTAAS   ,X2,02-FEB-2027,N,0000015.18,0000005.00,0000005.00,0000005.00,"
           "0000005.00,    ,           106,            530.00,0000020.00,0000001.00,01-JAN-2027,       2\n")
    assert eod_loader.parse_slb_bhav(slb, day) == [
        ("2027-01-01", "ACUTAAS", "X2", "2027-02-02", 15.18, 5.0, 5.0, 5.0, 5.0, 106, 530.0, 20.0, 1.0, 2)]
    with pytest.raises(ValueError):
        eod_loader.parse_slb_bhav(slb.replace("01-JAN-2027", "31-DEC-2026"), day)
    assert eod_loader.parse_slb_open("Sr no,Security,Series,Exp Dt,Outstanding Quantity at the end of the day\n"
                                     "1,360ONE,X1,05-JAN-2027,222367\n", day) == [("2027-01-01", "360ONE", "X1", "2027-01-05", 222367)]
    short = ('"Security Name","Symbol Name","Trade Date","Quantity"\n"M&M LTD","M&M","31-Dec-2026","600"\n'
             '"M&M LTD","M&M","31-Dec-2026","50"\n')
    assert eod_loader.parse_short_selling(short) == [("2026-12-31", "M&M", 650)]
    surv = ("ScripCode,Symbol,Nse Exclusive,Status,Series,GSM,Long_Term_Additional_Surveillance_Measure (Long Term ASM),Filler4,ESM\n"
            "NA,20MICRONS,N,A,EQ,100,100,,100\nNA,AAATECH,N,A,EQ,100,1,,2\n")
    assert eod_loader.parse_surveillance(surv, day) == [
        ("2027-01-01", "AAATECH", "EQ", "Long_Term_Additional_Surveillance_Measure (Long Term ASM)", "1"),
        ("2027-01-01", "AAATECH", "EQ", "ESM", "2")]
    w52 = ('"Disclaimer - adjusted"\n"Effective for 01-Jan-2027"\n'
           '"SYMBOL","SERIES","Adjusted_52_Week_High","52_Week_High_Date","Adjusted_52_Week_Low","52_Week_Low_DT"\n'
           '"SBIN","EQ","912.5","05-DEC-2026","680.1","13-MAR-2026"\n"X","EQ","-","-","-","-"\n"Y","BL","1","01-JAN-2026","1","01-JAN-2026"\n')
    assert eod_loader.parse_week52(w52, day) == [("2027-01-01", "SBIN", "EQ", 912.5, "2026-12-05", 680.1, "2026-03-13")]
    with pytest.raises(ValueError):
        eod_loader.parse_week52(w52, dt.date(2027, 1, 4))
    assert eod_loader.parse_price_bands('Symbol,Series,Security Name,Band,Remarks\nSBIN,EQ,SBI,No Band,"-"\n', day) == [
        ("2027-01-01", "SBIN", "EQ", "No Band")]
    assert eod_loader.parse_pe("SYMBOL,SYMBOL P/E,ADJUSTED P/E\nTHERMAX,53.16,57.41\n", day) == [("2027-01-01", "THERMAX", 53.16, 57.41)]
    mtf = ("SEBI REPORT AS ON Reporting date 01-JAN-2027,,,\n,,,\nSr.No.,Particulars,Rs. In Lakhs ,\n1,Total,151.2,\n,,,\n"
           "Symbol,Name,Qty Fin by all the members(No.of Shares),Amt Fin by all the members(Rs. In Lakhs)\n"
           '20MICRONS,20 MICRONS LTD,269394,546.79\n"M&M","MAHINDRA, LTD",10,1.5\n')
    assert eod_loader.parse_mtf(mtf, day) == [("2027-01-01", "20MICRONS", 269394, 546.79), ("2027-01-01", "M&M", 10, 1.5)]
    with pytest.raises(ValueError):
        eod_loader.parse_mtf(mtf, dt.date(2026, 12, 31))


def test_daily_nse_files_redirect_is_missing_and_calendar_and_pledge_store(monkeypatch, tmp_path):
    files = _extras_fixture()
    ex, seen = _extras_env(monkeypatch, tmp_path, files, fii=[], daily_files=True)
    d = "01012027"
    daily = {
        f"SLBM_BC_{d}.DAT": "AAA LTD,AAA,X2,02-FEB-2027,N,1,2,2,2,2, ,10,20,3,1,01-JAN-2027,1\n",
        f"shortselling_{d}.csv": '"Security Name","Symbol Name","Trade Date","Quantity"\n"A","AAA","31-Dec-2026","5"\n',
        "PE_010127.csv": "SYMBOL,SYMBOL P/E,ADJUSTED P/E\nAAA,10,11\n",
    }

    class Resp(_FakeResponse):
        pass

    def fake_requests_get(url, headers=None, timeout=None, allow_redirects=True):
        assert allow_redirects is False
        name = url.rsplit("/", 1)[-1]
        if name in daily:
            return Resp(200, daily[name].encode())
        return Resp(302) if "slb_openpos" in name else Resp(404)

    api = {
        "event-calendar": [{"symbol": "AAA", "company": "AAA Ltd", "purpose": "Financial Results", "bm_desc": "Q3", "date": "15-Jan-2027"}],
        "corporate-board-meetings": [{"bm_symbol": "AAA", "bm_date": "15-Jan-2027", "bm_purpose": "Financial Results", "bm_desc": "Q3 results"},
                                     {"bm_symbol": "BBB", "bm_date": "20-Jan-2027", "bm_purpose": "Fund Raising", "bm_desc": "QIP"}],
        "corporate-pledgedata": {"data": [{"comName": f"Company {i} Limited", "shp": "30-Sep-2026", "totIssuedShares": "1000",
                                           "totPromoterHolding": "600", "totPublicHolding": "400", "numSharesPledged": "60",
                                           "percPromoterHolding": "60.00", "percSharesPledged": "6.00", "broadcastDt": "x"}
                                          for i in range(120)] + [{"comName": "Nobody Ltd", "shp": "30-Sep-2026"}]},
    }
    monkeypatch.setattr(ex, "_api_json", lambda url: next(v for k, v in api.items() if k in url))
    files["EQUITY_L.csv"] = "SYMBOL,NAME OF COMPANY, SERIES\n" + "".join(f"C{i},COMPANY {i} LTD,EQ\n" for i in range(120))
    monkeypatch.setattr(ex.requests, "get", fake_requests_get)
    ex.sync_extras(5)
    c = sqlite3.connect(tmp_path / "eod.db")
    q = lambda sql: c.execute(sql).fetchall()
    assert q("SELECT symbol, close, range_high FROM slb_bhav") == [("AAA", 2.0, 3.0)]
    assert q("SELECT * FROM short_selling") == [("2026-12-31", "AAA", 5)]
    assert q("SELECT dataset FROM extras_sessions WHERE dataset IN ('slb_open_pos','week52','slb_bhav') ORDER BY 1") == [("slb_bhav",)]
    assert q("SELECT symbol, event_date, purpose, description FROM corp_calendar ORDER BY 1") == [
        ("AAA", "2027-01-15", "Financial Results", "Q3 results"), ("BBB", "2027-01-20", "Fund Raising", "QIP")]
    assert q("SELECT COUNT(*), MIN(free_float_pct), MIN(pledged_pct_promoter) FROM shareholding") == [(120, 40.0, 10.0)]
    calls = len([u for u in seen if "EQUITY_L" in u])
    ex.sync_extras(5)
    assert len([u for u in seen if "EQUITY_L" in u]) == calls  # pledge list is read once a week
    c.close()


def test_macro_events_csv_is_complete_sorted_and_loads(monkeypatch, tmp_path):
    with open(eod_loader.MACRO_EVENTS_CSV, encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert [(r["date_ist"], r["time_ist"]) for r in rows] == sorted((r["date_ist"], r["time_ist"]) for r in rows)
    years = lambda event: {r["date_ist"][:4] for r in rows if r["event"] == event}
    for event in ("RBI_MPC", "UNION_BUDGET", "FOMC", "US_CPI", "INDIA_CPI"):
        assert {"2021", "2022", "2023", "2024", "2025", "2026"} <= years(event)
    assert all(r["source_url"].startswith("https://") for r in rows)
    fomc = [r for r in rows if r["event"] == "FOMC"]
    assert all(r["time_ist"] in ("23:30", "00:30") for r in fomc)
    monkeypatch.setattr(eod_loader, "DB", tmp_path / "eod.db")
    conn = eod_loader.connect()
    assert eod_loader.sync_macro_events(conn).startswith(f"{len(rows)} events")
    assert conn.execute("SELECT COUNT(*) FROM macro_events WHERE event='UNION_BUDGET' AND date_ist='2024-07-23'").fetchone()[0] == 1
    conn.close()


def test_index_close_parser_reads_every_index():
    head = "Index Name,Index Date,Open Index Value,High Index Value,Low Index Value,Closing Index Value,Points Change,Change(%),Volume,Turnover (Rs. Cr.),P/E,P/B,Div Yield\n"
    body = "".join(f"Idx {i},01-01-2027,1,2,0.5,1.5,0.1,.2,100,5.5,20,3,1\n" for i in range(20))
    body += "India VIX,01-01-2027,13.365,13.7325,13.025,13.28,-0.08,-.62,-,-,-,-,-\n"
    rows = eod_loader.parse_index_close(head + body, dt.date(2027, 1, 1))
    assert rows[-1] == ("2027-01-01", "India VIX", 13.365, 13.7325, 13.025, 13.28, -0.62, None, None, None, None, None)
    with pytest.raises(ValueError):
        eod_loader.parse_index_close(head + body, dt.date(2027, 1, 4))
    us = head + "".join(f"Idx {i},04-11-2023,1,2,0.5,1.5,0.1,.2,100,5.5,20,3,1\n" for i in range(20))
    assert eod_loader.parse_index_close(us, dt.date(2023, 4, 11))[0][0] == "2023-04-11"
    with pytest.raises(ValueError):
        eod_loader.parse_index_close(us, dt.date(2023, 11, 5))


def test_recording_check_reports_volume_gaps_and_tick_steps(tmp_path):
    import pyarrow as pa
    import recording_check as rc

    day, t0 = "2027-01-01", dt.datetime(2027, 1, 1, 9, 15, tzinfo=rc.IST).timestamp()
    rows = []
    for i in range(10):
        rows.append({"minute_ts": t0 + 60 * i, "segment": "CASH", "symbol": "SBIN", "packet_count": 5, "observed_seconds": 60,
                     "open": 800 + 0.05 * i, "high": 800.1 + 0.05 * i, "low": 800.0, "close": 800 + 0.05 * i,
                     "volume_end": 1000 * (i + 1), "missing_data_flag": int(i == 3)})
        rows.append({"minute_ts": t0 + 60 * i, "segment": "INDEX", "symbol": "NIFTY 50", "packet_count": 5, "observed_seconds": 60,
                     "open": 25000, "high": 25000, "low": 25000, "close": 25000, "volume_end": 0, "missing_data_flag": 0})
    pq.write_table(pa.Table.from_pylist(rows), tmp_path / f"kotak_full_{day}.summary_1m.parquet")
    pq.write_table(pa.Table.from_pylist([{"id": 1, "ts": t0, "event_type": "DISCONNECT", "gap_sec": None, "message": None},
                                         {"id": 2, "ts": t0 + 9, "event_type": "RECONNECT", "gap_sec": 9.0, "message": None}]),
                   tmp_path / f"kotak_full_{day}.feed_events.parquet")
    pq.write_table(pa.Table.from_pylist([{"started_ts": t0 - 900, "tick_count": 20}]), tmp_path / f"kotak_full_{day}.session_meta.parquet")
    eod = sqlite3.connect(":memory:")
    eod.execute("CREATE TABLE eod_bhavcopy (trade_date TEXT, symbol TEXT, series TEXT, tot_vol INTEGER)")
    eod.execute("INSERT INTO eod_bhavcopy VALUES (?, 'SBIN', 'EQ', 12500)", (day,))
    eod.execute("CREATE TABLE week52 (trade_date TEXT, symbol TEXT, series TEXT, high REAL, low REAL)")
    eod.execute("INSERT INTO week52 VALUES (?, 'SBIN', 'EQ', 805, 600)", (day,))
    assert rc.recorded_days(tmp_path) == [day]
    r = rc.check_day(tmp_path, day, eod)
    assert (r["started"], r["first_minute"], r["disconnects"], r["gap_sec"]) == ("09:00", "09:15", 1, 9.0)
    assert r["missing_minutes_pct"] == {"CASH": 10.0, "INDEX": 0.0}
    assert r["volume"]["median_pct"] == 80.0 and r["volume"]["below_95_pct"] == 1
    assert r["near_52w"] == ["SBIN high"]
    assert r["tick_steps"] == {"CASH 500-1000": {"0.05": 1}}


def test_icici_preopen_joins_quote_and_depth_in_window(monkeypatch, tmp_path):
    import icici_preopen as ip
    import preopen_common as pc

    rows = [("3045", "CASH", "SBIN", "")]
    token_to_info, _ = recorder_common.build_maps(rows)
    q = queue.Queue()
    feed = ip.PreopenFeed(None, token_to_info, q, 1000.0, 2000.0)
    assert (feed._open_ts, feed._close_ts) == (2001.0, 2060.0)  # no silence reconnects in the window
    clock = {"t": 999.0}
    monkeypatch.setattr(ip.time, "time", lambda: clock["t"])
    quote = ["4.1!3045", 805.0, 810.5, 815.0, 799.0, 1.2, 810.45, 100, 810.55, 200, 7, 808.0, 123456, 700, 900, 1e8, "", 729.5, 891.55, 1798700000, 800.0]
    depth = ["4.2!3045", 1798700001, [[810.45, 100, 3, "", 810.55, 200, 4, ""], [0, 0, 0, "", 810.6, 50, 1, ""]]]
    feed._on_stock(quote)  # before 09:00
    clock["t"] = 1000.0
    feed._on_stock(quote)
    clock["t"] = 1001.5
    feed._on_stock(depth)
    clock["t"] = 1001.7
    feed._on_stock(depth)  # unchanged: dropped
    clock["t"] = 2500.0
    feed._on_stock(quote)  # after 09:15
    evs = _drain(q)
    assert [(e["ts"], e["store"]) for e in evs] == [(1000.0, True), (1001.5, True)]
    first, second = (e["fields"] for e in evs)
    assert (first["ltp"], first["total_buy_qty"], first["total_sell_qty"], first["best_bid"], first["book"]) == (810.5, 700, 900, 810.45, None)
    assert second["ltp"] == 810.5 and json.loads(second["book"]) == {"bids": [[810.45, 100, 3]], "asks": [[810.55, 200, 4], [810.6, 50, 1]]}
    w = pc.PreopenWriter(tmp_path / "i.db", token_to_info)
    for e in evs:
        w.add(e)
    assert w.snapshot("end") == 1
    w.close()
    c = sqlite3.connect(tmp_path / "i.db")
    assert c.execute("SELECT ltp, total_buy_qty, best_ask FROM snapshots").fetchone() == (810.5, 700, 810.55)
    assert json.loads(zlib.decompress(c.execute("SELECT raw FROM packets ORDER BY ts DESC").fetchone()[0]))[0] == "4.2!3045"
    c.close()


def test_preopen_exits_78_without_a_session_and_0_on_a_holiday(monkeypatch):
    import preopen_common as pc

    monkeypatch.setattr(pc, "is_trading_day", lambda d, day: False)
    assert pc.run_preopen("icici", lambda: 1 / 0, None, None) == 0
    monkeypatch.setattr(pc, "is_trading_day", lambda d, day: True)
    monkeypatch.setattr(pc, "today_ts", lambda hhmm: time.time() + 3600)

    def refused():
        raise recorder_common.LoginRejected("ICICI: no session")

    assert pc.run_preopen("icici", refused, None, None) == 78
