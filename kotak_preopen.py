#!/usr/bin/env python3
"""Kotak Neo pre-open recorder: the 09:00-09:15 packets that kotak_recorder.py drops, in their own file.

Runs beside kotak_recorder.py with its own login (Neo keeps both sessions; two sessions were checked
side by side on 2027-01-02). File format, window and settings: preopen_common.py.
Output: full_depth_data/kotak/preopen/kotak_preopen_YYYY-MM-DD.db. The kotak-preopen timer starts it
at 08:55 IST; it ends by itself at 09:15. Instruments: the recorder's list (Nifty 200, EXTRA_SYMBOLS,
futures, EXTRA_INDICES; no options). Run: `python3 kotak_preopen.py`.
"""

from __future__ import annotations

import time

import kotak_recorder
from preopen_common import PreopenMixin, book_json, num, run_preopen
from recorder_common import recording_symbols


def packet_fields(m) -> dict:
    """The fields of one Neo message that matter in pre-open; the book as [[price, qty, orders], ...]."""
    side = lambda levels: [[num(x.price), num(x.quantity, int), num(getattr(x, "orders", None), int)] for x in levels or []]
    bids, asks = side(getattr(m, "buy", None)), side(getattr(m, "sell", None))
    return {
        "exchange_ts": num(getattr(m, "last_update_time", None), int),
        "ltp": num(getattr(m, "last_traded_price", None)),
        "prev_close": num(getattr(m, "close_price", None)),
        "cum_vol": num(getattr(m, "volume_traded_today", None), int),
        "total_buy_qty": num(getattr(m, "total_buy_quantity", None), int),
        "total_sell_qty": num(getattr(m, "total_sell_quantity", None), int),
        "best_bid": bids[0][0] if bids else None,
        "best_ask": asks[0][0] if asks else None,
        "book": book_json(bids, asks),
    }


def _raw(m):
    return m.model_dump() if hasattr(m, "model_dump") else vars(m)


class PreopenFeed(PreopenMixin, kotak_recorder.FullDepthKotakFeed):
    """The recorder's Kotak feed with a pre-open window; every changed packet goes to the queue."""

    BROKER = "Kotak pre-open"

    def _on_message(self, m):
        ts = time.time()
        if not self.in_market(ts) or m.type not in ("scrip", "index"):
            return
        key = self._resolve(m)
        if key is not None:
            self.offer(key, ts, packet_fields(m), lambda: _raw(m))


def main() -> int:
    return run_preopen(
        "kotak",
        kotak_recorder.get_authenticated_client,
        lambda client, today: kotak_recorder._fetch_rows(client, recording_symbols(), today),
        PreopenFeed,
    )


if __name__ == "__main__":
    raise SystemExit(main())
