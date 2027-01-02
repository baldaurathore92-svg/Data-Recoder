#!/usr/bin/env python3
"""Read-only quality check of finished recordings against NSE's end-of-day files.

For each day (Parquet files in the recordings directory, data/eod.db for NSE):
- volume: the last recorded cumulative volume of every CASH symbol against the bhavcopy volume. A
  recording that missed packets still ends at the right cumulative volume, so a low ratio means the
  last minutes are missing, or the symbol stopped ticking.
- gaps: feed disconnects, and minutes flagged missing per segment (no packet, or too few seconds seen).
- tick size: the smallest price step seen per symbol, by price bucket.
- 52-week: recorded symbols within 1% of their 52-week high or low (week52, from the EOD extras).

Kotak sends no exchange sequence number, so a packet gap cannot be counted directly; the volume
check is the test for lost data. Run: `python3 recording_check.py [--days N] [--json]`.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import re
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow.parquet as pq

BASE = Path(__file__).resolve().parent
RECORDINGS = Path(os.getenv("RECORDINGS_DIR", BASE / "full_depth_data" / "kotak" / "recordings"))
EOD_DB = Path(os.getenv("EOD_DB_PATH", BASE / "data" / "eod.db"))
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
PRICE_BUCKETS = (0, 100, 250, 500, 1000, 2500, 5000, 10000, 20000, math.inf)


def recorded_days(folder: Path) -> list[str]:
    found = (re.search(r"_full_(\d{4}-\d{2}-\d{2})\.", p.name) for p in folder.glob("*_full_*.summary_1m.parquet"))
    return sorted({m.group(1) for m in found if m})


def _file(folder: Path, day: str, part: str) -> Path:
    return next(folder.glob(f"*_full_{day}.{part}.parquet"))


def tick_step(prices) -> float | None:
    """Smallest positive step between distinct prices, in rupees to 2 decimals (None if one price)."""
    paise = sorted({round(p * 100) for p in prices if p and p > 0})
    steps = [b - a for a, b in zip(paise, paise[1:]) if b > a]
    return min(steps) / 100 if steps else None


def bucket(price: float) -> str:
    for low, high in zip(PRICE_BUCKETS, PRICE_BUCKETS[1:]):
        if low <= price < high:
            return f"{low:g}-{high:g}" if high != math.inf else f"{low:g}+"
    return "?"


def check_day(folder: Path, day: str, eod: sqlite3.Connection | None) -> dict:
    cols = ["minute_ts", "segment", "symbol", "packet_count", "observed_seconds", "open", "high", "low", "close",
            "volume_end", "missing_data_flag"]
    rows = pq.read_table(_file(folder, day, "summary_1m"), columns=cols).to_pylist()
    events = pq.read_table(_file(folder, day, "feed_events")).to_pylist()
    meta = pq.read_table(_file(folder, day, "session_meta")).to_pylist()[0]
    last_vol: dict[str, int] = {}
    prices: dict[tuple[str, str], list[float]] = defaultdict(list)
    closes: dict = {}
    minutes: Counter = Counter()
    missing: Counter = Counter()
    missing_by_symbol: Counter = Counter()
    first_min, last_min = min(r["minute_ts"] for r in rows), max(r["minute_ts"] for r in rows)
    for r in rows:
        key = (r["segment"], r["symbol"])
        minutes[r["segment"]] += 1
        if r["missing_data_flag"]:
            missing[r["segment"]] += 1
            missing_by_symbol[key] += 1
        if r["segment"] == "CASH" and r["volume_end"] is not None:
            last_vol[r["symbol"]] = max(last_vol.get(r["symbol"], 0), int(r["volume_end"]))
        if r["segment"] != "INDEX":
            prices[key] += [r[c] for c in ("open", "high", "low", "close") if r[c]]
        if r["close"] and r["minute_ts"] >= closes.get(key, (0, 0))[0]:
            closes[key] = (r["minute_ts"], r["close"])
    closes = {k: v[1] for k, v in closes.items()}
    out: dict = {
        "day": day,
        "started": dt.datetime.fromtimestamp(meta["started_ts"], IST).strftime("%H:%M"),
        "first_minute": dt.datetime.fromtimestamp(first_min, IST).strftime("%H:%M"),
        "last_minute": dt.datetime.fromtimestamp(last_min, IST).strftime("%H:%M"),
        "ticks": meta["tick_count"],
        "disconnects": sum(e["event_type"] == "DISCONNECT" for e in events),
        "gap_sec": round(sum(e["gap_sec"] or 0 for e in events if e["event_type"] == "RECONNECT"), 1),
        "missing_minutes_pct": {s: round(missing[s] * 100 / minutes[s], 2) for s in sorted(minutes)},
        "worst_missing": [f"{s}:{y} {n}" for (s, y), n in missing_by_symbol.most_common(5)],
    }
    # Volume against the bhavcopy.
    if eod is not None:
        bhav = dict(eod.execute("SELECT symbol, tot_vol FROM eod_bhavcopy WHERE trade_date=? AND series='EQ'", (day,)))
        ratios = {s: v / bhav[s] for s, v in last_vol.items() if bhav.get(s)}
        if ratios:
            values = sorted(ratios.values())
            out["volume"] = {
                "symbols": len(values),
                "median_pct": round(values[len(values) // 2] * 100, 2),
                "below_99_pct": sum(v < 0.99 for v in values),
                "below_95_pct": sum(v < 0.95 for v in values),
                "above_101_pct": sum(v > 1.01 for v in values),
                "worst": [f"{s} {ratios[s] * 100:.1f}%" for s in sorted(ratios, key=ratios.get)[:5]],
            }
        near = []
        for (seg, sym), close in closes.items():
            if seg != "CASH":
                continue
            w = eod.execute("SELECT high, low FROM week52 WHERE trade_date=? AND symbol=? AND series='EQ'",
                            (day, sym)).fetchone() if _has_table(eod, "week52") else None
            if w and w[0] and close >= w[0] * 0.99:
                near.append(f"{sym} high")
            elif w and w[1] and close <= w[1] * 1.01:
                near.append(f"{sym} low")
        out["near_52w"] = near
    # Tick size by price bucket.
    ticks: dict[str, Counter] = defaultdict(Counter)
    for (seg, sym), values in prices.items():
        step = tick_step(values)
        if step and (seg, sym) in closes:
            ticks[f"{seg} {bucket(closes[(seg, sym)])}"][f"{step:g}"] += 1
    out["tick_steps"] = {k: dict(v.most_common(3)) for k, v in sorted(ticks.items())}
    return out


def _has_table(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=5)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    eod = sqlite3.connect(f"file:{EOD_DB}?mode=ro", uri=True) if EOD_DB.exists() else None
    report = [check_day(RECORDINGS, day, eod) for day in recorded_days(RECORDINGS)[-args.days:]]
    if args.json:
        print(json.dumps(report, indent=1))
    else:
        for r in report:
            print(f"== {r['day']}  start {r['started']}  minutes {r['first_minute']}-{r['last_minute']}  ticks {r['ticks']:,}")
            print(f"   disconnects {r['disconnects']}  gap {r['gap_sec']} s  missing minutes % {r['missing_minutes_pct']}")
            print(f"   most missing: {', '.join(r['worst_missing']) or '-'}")
            if "volume" in r:
                v = r["volume"]
                print(f"   volume vs bhavcopy: {v['symbols']} symbols, median {v['median_pct']}%, <99% {v['below_99_pct']}, "
                      f"<95% {v['below_95_pct']}, >101% {v['above_101_pct']}; worst {', '.join(v['worst'])}")
            if r.get("near_52w"):
                print(f"   within 1% of 52-week high/low: {', '.join(r['near_52w'])}")
            print(f"   tick steps: {r['tick_steps']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
