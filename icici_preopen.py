#!/usr/bin/env python3
"""ICICI Breeze pre-open recorder: the 09:00-09:15 quotes and depth that icici_recorder.py drops.

Uses the day's Breeze session stored by `icici_recorder.py login` (data/icici_session.json, read only),
so that login has to be done before 08:55. It opens a second Breeze socket beside icici_recorder.py.
Whether Breeze keeps two sockets of one session open together is not documented: the first morning
has to show it (look for repeated "[FEED]" reconnects in either log). If Breeze drops one, disable the
timer: `systemctl disable --now data-recorder-icici-preopen.timer`.

File format, window and settings: preopen_common.py. Output:
full_depth_data/icici/preopen/icici_preopen_YYYY-MM-DD.db. Breeze sends quotes ("4.1!token": ltp,
total buy and sell quantity, cumulative volume) and depth ("4.2!token") as separate events; each
stored row joins the latest of both. Run: `python3 icici_preopen.py`.
"""

from __future__ import annotations

import time

import icici_recorder as ir
from preopen_common import PreopenMixin, book_json, run_preopen
from recorder_common import recording_symbols


class PreopenFeed(PreopenMixin, ir.FullDepthICICIFeed):
    BROKER = "ICICI pre-open"

    def __init__(self, client, token_to_info, tick_queue, start_ts: float, end_ts: float):
        super().__init__(client, token_to_info, tick_queue, start_ts, end_ts)
        self._state: dict = {}

    def _on_stock(self, d):
        ts = time.time()
        if not self.in_market(ts) or not isinstance(d, list) or not d or not isinstance(d[0], str) or "!" not in d[0]:
            return
        kind, token = d[0].split("!", 1)
        key = self._by_token.get(token)
        if key is None:
            return
        state = self._state.setdefault(key, {"exchange_ts": None, "ltp": None, "prev_close": None, "cum_vol": None,
                                             "total_buy_qty": None, "total_sell_qty": None, "best_bid": None,
                                             "best_ask": None, "book": None})
        if kind.endswith(".1"):
            q = ir.parse_quote(d)
            state.update(exchange_ts=q.get("ltt"), ltp=q["ltp"], prev_close=q.get("prev_close"), cum_vol=q.get("cum_vol"),
                         total_buy_qty=q.get("tbq"), total_sell_qty=q.get("tsq"))
            if state["book"] is None:  # no depth yet: the quote's best prices
                state.update(best_bid=q["best_bid"], best_ask=q["best_ask"])
        elif kind.endswith(".2"):
            ets, bids, asks = ir.parse_depth(d)
            side = lambda levels: [[x["price"], x["quantity"], x["orders"]] for x in levels if x["price"] or x["quantity"]]
            b, a = side(bids), side(asks)
            state.update(exchange_ts=ets, book=book_json(b, a), best_bid=b[0][0] if b else None, best_ask=a[0][0] if a else None)
        else:
            return
        self.offer(key, ts, dict(state), d)


def main() -> int:
    return run_preopen(
        "icici",
        ir.get_authenticated_client,
        lambda client, today: ir._fetch_rows(recording_symbols(), today),
        PreopenFeed,
    )


if __name__ == "__main__":
    raise SystemExit(main())
