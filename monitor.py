#!/usr/bin/env python3
"""Read-only monitor for one server's recorders: feed health and Level 2 buyer/seller pressure.

    venv/bin/python monitor.py report --base /home/datarec/Data-Recoder-kotak --base /home/datarec/Data-Recoder-angel \
        --symbols APARINDS,FORCEMOT,WELCORP --minutes 15 [--out FILE] [--telegram]

Each --base is a recorder clone; its newest `full_depth_data/<source>/recordings/<source>_full_<date>.db` is read
with a read-only connection, so the recorder is never blocked. The report has three parts:

- Health per source: packets per second, symbols heard in the last 5 minutes, age of the last tick, feed events
  (disconnects, restarts, warnings, errors), minutes flagged as missing data and the share of invalid books.
- Disk: free space and how many trading days it lasts at today's growth rate (SQLite only; Parquet adds more).
- Pressure per symbol (cash, last --minutes, from depth_summary_1m): estimated buyer vs seller aggressor volume,
  top-5 bid vs ask value, cancels, liquidity collapses, and the whole-book buy vs sell quantity of the last book.
  With two sources, the delay of the second source is measured as the seconds it needs to reach the same
  cumulative volume as the first.

The aggressor volumes are estimates: brokers send snapshots, not every trade.
"""

from __future__ import annotations

import argparse
import datetime as dt
import glob
import os
import shutil
import sqlite3
import statistics
import sys
import time
from pathlib import Path

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
SESSION_MINUTES = 375  # 09:15-15:30
EVENT_KINDS = ("DISCONNECT", "RECONNECT", "RESTART_GAP", "STALE_FEED", "FEED_WARNING", "FEED_ERROR", "SUBSCRIPTION_ERROR")


def newest_session(base: Path) -> tuple[str, Path] | None:
    """(source, path) of the newest session file under a recorder clone, or None."""
    files = sorted(glob.glob(str(base / "full_depth_data" / "*" / "recordings" / "*_full_????-??-??.db")))
    if not files:
        return None
    path = Path(files[-1])
    return path.name.split("_full_")[0], path


def open_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    conn.execute("PRAGMA query_only=1")
    return conn


def hhmm(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts, IST).strftime("%H:%M")


def health(conn: sqlite3.Connection, now: float) -> dict:
    last = conn.execute("SELECT MAX(ts) FROM ticks").fetchone()[0]
    first = conn.execute("SELECT MIN(ts) FROM ticks").fetchone()[0]
    if last is None:
        return {"empty": True}
    since = last - 300
    rate = conn.execute("SELECT COUNT(*) FROM ticks WHERE ts>=?", (since,)).fetchone()[0] / 300.0
    heard = conn.execute("SELECT COUNT(DISTINCT segment||':'||symbol) FROM ticks WHERE ts>=?", (since,)).fetchone()[0]
    known = conn.execute("SELECT COUNT(DISTINCT segment||':'||symbol) FROM ticks").fetchone()[0]
    events = dict(conn.execute("SELECT event_type, COUNT(*) FROM feed_events GROUP BY event_type").fetchall())
    gap = conn.execute("SELECT COALESCE(SUM(gap_sec),0) FROM feed_events WHERE event_type IN ('DISCONNECT','RESTART_GAP')").fetchone()[0]
    m = conn.execute(
        "SELECT COUNT(*), COALESCE(SUM(missing_data_flag),0), COALESCE(SUM(depth_packet_count),0), "
        "COALESCE(SUM(invalid_book_count),0) FROM depth_summary_1m WHERE minute_ts>=? AND segment!='INDEX'",
        (last - 900,),
    ).fetchone()
    return {
        "empty": False, "first": first, "last": last, "age": now - last, "rate": rate, "heard": heard, "known": known,
        "events": {k: events.get(k, 0) for k in EVENT_KINDS if events.get(k)}, "gap_sec": gap or 0,
        "missing_share": (m[1] / m[0]) if m[0] else 0.0, "invalid_share": (m[3] / m[2]) if m[2] else 0.0,
    }


def closed_before(conn: sqlite3.Connection) -> float:
    """Watermark of published (closed, immutable) summary minutes; +inf for a file without one."""
    try:
        row = conn.execute("SELECT closed_before FROM summary_publication WHERE id=1").fetchone()
    except sqlite3.OperationalError:
        return float("inf")
    return row[0] if row else float("inf")


def pressure(conn: sqlite3.Connection, symbol: str, minutes: int) -> dict | None:
    cb = closed_before(conn)
    last = conn.execute(
        "SELECT MAX(minute_ts) FROM depth_summary_1m WHERE symbol=? AND segment='CASH' AND minute_ts<?", (symbol, cb)
    ).fetchone()[0]
    if last is None:
        return None
    rows = conn.execute(
        "SELECT minute_ts, open, close, volume_delta, estimated_buy_aggressor_volume, estimated_sell_aggressor_volume, "
        "bid_value_top5_time_avg, ask_value_top5_time_avg, book_imbalance_time_avg, bid_cancel_candidate_count, "
        "ask_cancel_candidate_count, liquidity_collapse_count FROM depth_summary_1m "
        "WHERE symbol=? AND segment='CASH' AND minute_ts>? AND minute_ts<? ORDER BY minute_ts",
        (symbol, last - minutes * 60, cb),
    ).fetchall()
    if not rows:
        return None
    buy, sell = sum(r[4] for r in rows), sum(r[5] for r in rows)
    avg = lambda i: sum((r[i] or 0) for r in rows) / len(rows)
    tick = conn.execute(
        "SELECT ltp, prev_close, day_high, day_low FROM ticks WHERE symbol=? AND segment='CASH' ORDER BY id DESC LIMIT 1",
        (symbol,),
    ).fetchone()
    book = conn.execute(
        "SELECT total_buy_qty, total_sell_qty FROM depth5 WHERE symbol=? AND segment='CASH' AND book_valid=1 "
        "ORDER BY event_id DESC LIMIT 1",
        (symbol,),
    ).fetchone()
    return {
        "from": rows[0][0], "to": rows[-1][0], "minutes": len(rows), "open": rows[0][1], "close": rows[-1][2],
        "volume": sum(r[3] for r in rows), "buy": buy, "sell": sell,
        "buy_share": 100.0 * buy / (buy + sell) if buy + sell else None,
        "bid5": avg(6), "ask5": avg(7), "imbalance": avg(8),
        "cancels": (sum(r[9] for r in rows), sum(r[10] for r in rows)), "collapses": sum(r[11] for r in rows),
        "ltp": tick[0] if tick else None, "prev_close": tick[1] if tick else None,
        "high": tick[2] if tick else None, "low": tick[3] if tick else None,
        "book_buy": book[0] if book else None, "book_sell": book[1] if book else None,
    }


def lag_seconds(lead: sqlite3.Connection, late: sqlite3.Connection, symbols: list[str]) -> float | None:
    """Median seconds the second source needs to reach the cumulative volume the first source showed."""
    lags = []
    for sym in symbols:
        top = late.execute("SELECT MAX(cum_vol) FROM ticks WHERE symbol=? AND segment='CASH'", (sym,)).fetchone()[0]
        if not top:
            continue
        for frac in (0.990, 0.995, 0.999):
            v = top * frac
            t_late = late.execute("SELECT MIN(ts) FROM ticks WHERE symbol=? AND segment='CASH' AND cum_vol>=?", (sym, v)).fetchone()[0]
            t_lead = lead.execute("SELECT MIN(ts) FROM ticks WHERE symbol=? AND segment='CASH' AND cum_vol>=?", (sym, v)).fetchone()[0]
            if t_late and t_lead:
                lags.append(t_late - t_lead)
    return statistics.median(lags) if lags else None


def verdict(p: dict) -> str:
    """One plain line: who is in charge in the trades, and whether the book agrees."""
    if p["buy_share"] is None:
        return "no trades"
    side = "buyers" if p["buy_share"] >= 60 else "sellers" if p["buy_share"] <= 40 else "balanced"
    moved = (p["close"] or 0) - (p["open"] or 0)
    notes = []
    if side == "buyers" and moved <= 0:
        notes.append("buying absorbed: price did not rise")
    if side == "sellers" and moved >= 0:
        notes.append("selling absorbed: price did not fall")
    if p["book_buy"] and p["book_sell"]:
        ratio = p["book_sell"] / p["book_buy"]
        if ratio >= 2:
            notes.append(f"whole book {ratio:.1f}x more sell qty")
        elif ratio <= 0.5:
            notes.append(f"whole book {1 / ratio:.1f}x more buy qty")
    return side + (" | " + "; ".join(notes) if notes else "")


def report(bases: list[Path], symbols: list[str], minutes: int, now: float | None = None) -> str:
    now = now or time.time()
    lines = [f"MONITOR {dt.datetime.fromtimestamp(now, IST):%Y-%m-%d %H:%M:%S} IST | pressure window {minutes} min (cash)"]
    sessions = []
    for base in bases:
        found = newest_session(base)
        if not found:
            lines.append(f"!! {base}: no session file")
            continue
        sessions.append((found[0], found[1], open_ro(found[1])))
    if not sessions:
        return "\n".join(lines)

    lines.append("\n== HEALTH")
    day_bytes = 0.0
    for src, path, conn in sessions:
        h = health(conn, now)
        if h["empty"]:
            lines.append(f"{src}: no ticks yet ({path.name})")
            continue
        size = os.path.getsize(path) + (os.path.getsize(f"{path}-wal") if os.path.exists(f"{path}-wal") else 0)
        elapsed = max(1.0, (h["last"] - h["first"]) / 60.0)
        day_bytes += size / elapsed * SESSION_MINUTES
        warn = []
        if h["age"] > 120:
            warn.append(f"LAST TICK {h['age']:.0f}s AGO")
        if h["heard"] < 0.9 * h["known"]:
            warn.append(f"only {h['heard']}/{h['known']} instruments heard in 5 min")
        if h["missing_share"] > 0.05:
            warn.append(f"{h['missing_share']:.0%} minutes flagged missing")
        lines.append(
            f"{src}: {h['rate']:.0f} packets/s | heard {h['heard']}/{h['known']} instruments (5 min) | last tick "
            f"{h['age']:.0f}s ago | file {size / 1e9:.2f} GB | invalid books {h['invalid_share']:.1%} | events "
            f"{h['events'] or '-'} | gaps {h['gap_sec']:.0f}s" + (" | !! " + "; ".join(warn) if warn else " | OK")
        )
    if len(sessions) >= 2:
        lag = lag_seconds(sessions[0][2], sessions[1][2], symbols or ["HDFCBANK", "RELIANCE", "SBIN", "INFY"])
        if lag is not None:
            lines.append(f"delay of {sessions[1][0]} behind {sessions[0][0]}: {lag:+.0f}s (same cumulative volume)")
    free = shutil.disk_usage(sessions[0][1].parent).free
    if day_bytes:
        lines.append(f"disk: {free / 1e9:.1f} GB free | all sources ≈ {day_bytes / 1e9:.1f} GB/day of SQLite -> "
                     f"≈ {free / day_bytes:.1f} trading days (archive keeps 5 days; Parquet adds more)")

    for sym in symbols:
        lines.append(f"\n== {sym}")
        for src, _, conn in sessions:
            p = pressure(conn, sym, minutes)
            if p is None:
                lines.append(f"  {src}: not recorded")
                continue
            day = f"{(p['ltp'] / p['prev_close'] - 1) * 100:+.2f}%" if p["ltp"] and p["prev_close"] else "?"
            share = f"{p['buy_share']:.0f}%" if p["buy_share"] is not None else "-"
            book = (f"{p['book_buy']:,}/{p['book_sell']:,}" if p["book_buy"] is not None else "-")
            lines.append(
                f"  {src} {hhmm(p['from'])}-{hhmm(p['to'])} ({p['minutes']} min): price {p['open']:.2f}->{p['close']:.2f} "
                f"(day {day}, low {p['low']}, high {p['high']}) | volume {p['volume']:,} | buyers {p['buy']:,.0f} vs "
                f"sellers {p['sell']:,.0f} = buyer {share} | top-5 bid ₹{p['bid5'] / 1e5:.1f}L vs ask ₹{p['ask5'] / 1e5:.1f}L "
                f"(imb {p['imbalance']:+.2f}) | whole book buy/sell qty {book} | cancels {p['cancels'][0]}/{p['cancels'][1]} "
                f"| collapses {p['collapses']}"
            )
            lines.append(f"     -> {verdict(p)}")
    for _, _, conn in sessions:
        conn.close()
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("report", help="print health and pressure")
    r.add_argument("--base", action="append", required=True, help="recorder clone directory (repeat for each source)")
    r.add_argument("--symbols", default=os.getenv("MONITOR_SYMBOLS", ""), help="comma-separated NSE symbols")
    r.add_argument("--minutes", type=int, default=15)
    r.add_argument("--out", default=None, help="also append the report to this file")
    r.add_argument("--telegram", action="store_true", help="also send it when TELEGRAM_BOT_TOKEN/CHAT_ID are set")
    a = ap.parse_args(argv)
    if a.minutes < 1:
        ap.error("--minutes must be >= 1")
    symbols = sorted({s.strip().upper() for s in a.symbols.split(",") if s.strip()})
    text = report([Path(b) for b in a.base], symbols, a.minutes)
    print(text)
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        with open(a.out, "a", encoding="utf-8") as f:
            f.write(text + "\n\n")
    if a.telegram:
        import telegram_notify

        settings = telegram_notify.Settings()
        if settings.configured:
            telegram_notify.send(settings, text[:3900])
    return 0


if __name__ == "__main__":
    sys.exit(main())
