#!/usr/bin/env python3
"""ICICI Direct Breeze market-data recorder: exchange quotes plus five-level market depth.

Keys in .env: ICICI_API_KEY, ICICI_API_SECRET. Breeze sessions last until midnight, so log in every
morning:

    venv/bin/python icici_recorder.py login             # prints the Breeze login URL
    venv/bin/python icici_recorder.py login '<redirect URL or API session>'

The second call checks the API session with the customer-details API and stores it in
data/icici_session.json. Then `python icici_recorder.py` (or the systemd timer) records Nifty 200
plus EXTRA_SYMBOLS cash, one future per symbol and INDEX_FUTURES. No index: Breeze has no token for
the NIFTY 50 index in its security master; the other recorders and the NIFTY future cover it.

Breeze streams over Socket.IO (Engine.IO 4) at livestream.icicidirect.com: "join" with tokens such
as 4.1!2885 (quotes) and 4.2!2885 (depth), data in "stock" events. Quotes and depth come as separate
events; a depth event is stored with the latest quote values carried forward. The small Socket.IO
client here keeps the hash-locked requirements unchanged. The security master uses NSE exchange
tokens, the same as Kotak and Angel One. How many tokens one Breeze socket accepts is not
documented; the first day has to show it. Recorder only, with no order code.
"""

from __future__ import annotations

import base64
import csv
import datetime as dt
import functools
import io
import json
import sys
import time
import zipfile
from urllib.parse import parse_qs, quote, urlparse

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

KEYS = ("ICICI_API_KEY", "ICICI_API_SECRET")
API = "https://api.icicidirect.com/breezeapi/api/v1/"
LOGIN_URL = "https://api.icicidirect.com/apiuser/login?api_key={key}"
WS_URL = "wss://livestream.icicidirect.com/socket.io/?EIO=4&transport=websocket"
SECURITY_MASTER_URL = "https://directlink.icicidirect.com/MotherAppMaster/SecurityMaster.zip"
SESSION_FILE = BASE / "data" / "icici_session.json"
SCRIP_CACHE = BASE / "data" / "icici_scrip.db"
LOGIN_HINT = "venv/bin/python icici_recorder.py login"
SIO_UA = "python-socketio[client]/socket"  # what the official SDK sends
SUB_BATCH = 50  # tokens per "join" (each instrument has a quote and a depth token)
# Breeze names of the NSE index futures (ExchangeCode in FONSEScripMaster.txt) -> INDEX_FUTURES names.
INDEX_FUTURE_ALIASES = {
    "NIFTY 50": "NIFTY",
    "NIFTY BANK": "BANKNIFTY",
    "NIFTY FINANCIAL": "FINNIFTY",
    "NIFTY MIDCAP": "MIDCPNIFTY",
    "NIFTY NEXT 50": "NIFTYNXT50",
}


class BreezeClient:
    def __init__(self, api_key: str, user_id: str, session_key: str):
        self.api_key = api_key
        self.user_id = user_id
        self.session_key = session_key


# --- Login ---


def api_session_from(text: str) -> str:
    text = text.strip()
    if "://" in text or "apisession=" in text:
        value = parse_qs(urlparse(text).query).get("apisession", [""])[0]
        if not value:
            raise ValueError("the URL has no apisession")
        return value
    return text


def customer_session(api_key: str, api_session: str) -> tuple[str, str]:
    """(user_id, session_key) from the customer-details API; LoginRejected when Breeze refuses."""
    body = json.dumps({"SessionToken": api_session, "AppKey": api_key}, separators=(",", ":"))
    r = requests.get(API + "customerdetails", data=body, headers={"Content-Type": "application/json", **UA}, timeout=30)
    try:
        js = r.json()
    except ValueError:
        raise RuntimeError(f"Breeze customer details: HTTP {r.status_code}, not JSON") from None
    token = (js.get("Success") or {}).get("session_token") if isinstance(js.get("Success"), dict) else None
    if not token:
        raise LoginRejected(f"Breeze refused the API session: {js.get('Error') or r.status_code}")
    user_id, _, session_key = base64.b64decode(token).decode("ascii").partition(":")
    return user_id, session_key


def cmd_login(argv) -> int:
    env = read_credentials(KEYS)
    if not argv:
        print(LOGIN_URL.format(key=quote(env["ICICI_API_KEY"], safe="")))
        print("Open it, log in, then run: icici_recorder.py login '<the redirect URL>'")
        return 0
    api_session = api_session_from(argv[0])
    customer_session(env["ICICI_API_KEY"], api_session)
    daily_session.save(SESSION_FILE, {"api_session": api_session})
    print(f"ICICI session saved for {dt.date.today()} in {SESSION_FILE}")
    return 0


def get_authenticated_client() -> BreezeClient:
    env = read_credentials(KEYS)
    session = daily_session.load(SESSION_FILE, "ICICI", LOGIN_HINT)
    user_id, session_key = customer_session(env["ICICI_API_KEY"], session["api_session"])
    return BreezeClient(env["ICICI_API_KEY"], user_id, session_key)


# --- Symbols ---


def _master() -> dict[str, list[list[str]]]:
    r = requests.get(SECURITY_MASTER_URL, headers=UA, timeout=120)
    r.raise_for_status()
    out = {}
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        for name in ("NSEScripMaster.txt", "FONSEScripMaster.txt"):
            text = z.read(name).decode("utf-8", "replace")
            rows = list(csv.reader(io.StringIO(text), skipinitialspace=True))
            out[name] = rows[1:]
    return out


def _fetch_rows(symbols, today: dt.date) -> list[tuple]:
    """Cash and futures rows (NSE exchange tokens); the placeholder index row is dropped."""
    want, idx_want = set(symbols), set(index_futures())
    m = _master()
    cash = {c[-1].strip(): c[0].strip() for c in m["NSEScripMaster.txt"] if len(c) > 3 and c[2] == "EQ" and c[-1].strip() in want}

    def futures():
        by_sym: dict = {}
        for c in m["FONSEScripMaster.txt"]:
            if len(c) < 5 or c[1] not in ("FUTSTK", "FUTIDX"):
                continue
            name = c[-1].strip()
            if c[1] == "FUTIDX":
                name = INDEX_FUTURE_ALIASES.get(name, "")
                if name not in idx_want:
                    continue
            elif name not in want:
                continue
            try:
                exp = dt.datetime.strptime(c[4].strip(), "%d-%b-%Y").date()
            except ValueError:
                continue
            by_sym.setdefault(name, []).append((exp, c[0].strip()))
        return by_sym

    rows = instrument_rows(symbols, "-", "NIFTY 50", cash, futures, today, "Breeze NSE EQ")
    rows = [r for r in rows if r[1] != "INDEX"]
    # Breeze uses "4." for both NSE cash and NSE futures, so a token must be unique across the two.
    seen, out = set(), []
    for r in rows:
        if r[0] in seen:
            print(f"[SCRIP] Breeze token {r[0]} is both cash and future; {r[1]} {r[2]} left out")
            continue
        seen.add(r[0])
        out.append(r)
    return out


def symbol_maps(client):
    return load_symbol_maps(SCRIP_CACHE, lambda today: _fetch_rows(recording_symbols(), today), must_have=extra_symbols())


# --- Packets ---


def _num(x, cast=float):
    try:
        return cast(x)
    except (TypeError, ValueError):
        return None


def parse_quote(d: list) -> dict:
    """An NSE exchange-quote list: 21 fields for cash, 23 for F&O (the OI sits at 12 and 13)."""
    out = {"ltp": _num(d[2]), "day_high": _num(d[3]), "day_low": _num(d[4]),
           "best_bid": _num(d[6]), "best_ask": _num(d[8]), "ltq": _num(d[10], int), "atp": _num(d[11])}
    if len(d) == 21:
        out.update(cum_vol=_num(d[12], int), tbq=_num(d[13], int), tsq=_num(d[14], int),
                   lower=_num(d[17]), upper=_num(d[18]), ltt=_num(d[19]), prev_close=_num(d[20]), oi=0)
    elif len(d) == 23:
        out.update(oi=_num(d[12], int), cum_vol=_num(d[14], int), tbq=_num(d[15], int), tsq=_num(d[16], int),
                   lower=_num(d[19]), upper=_num(d[20]), ltt=_num(d[21]), prev_close=_num(d[22]))
    else:
        raise ValueError(f"unexpected Breeze quote length {len(d)}")
    return out


def parse_depth(d: list) -> tuple[float | None, list, list]:
    """(exchange time, bids, asks) of an NSE depth event: [symbol, time, [[bRate, bQty, bOrders, bFlag,
    sRate, sQty, sOrders, sFlag], ... up to 5]]."""
    bids, asks = [], []
    for lv in list(d[2] or [])[:5]:
        bids.append({"price": _num(lv[0]) or 0.0, "quantity": _num(lv[1], int) or 0, "orders": _num(lv[2], int) or 0})
        asks.append({"price": _num(lv[4]) or 0.0, "quantity": _num(lv[5], int) or 0, "orders": _num(lv[6], int) or 0})
    return _num(d[1]), bids, asks


# --- Feed (Socket.IO over a plain WebSocket) ---


class FullDepthICICIFeed(WebSocketFeed):
    BROKER = "ICICI"

    def __init__(self, client, token_to_info, tick_queue):
        super().__init__(client, token_to_info, tick_queue)
        self._by_token = {info["token"]: key for key, info in token_to_info.items()}
        self._ws_ref = None

    def _login(self):
        return get_authenticated_client()

    def _url(self):
        return WS_URL

    def _headers(self):
        return {"User-Agent": SIO_UA}

    def _ready_on_open(self):
        return False  # connected only after the Socket.IO connect ack ("40") and the joins

    def _subscribe(self, ws):
        self._ws_ref = ws  # the Engine.IO open packet ("0{...}") arrives next; see _on_text

    def _on_text(self, text):
        ws = self._ws_ref
        if text.startswith("0"):  # Engine.IO open: answer with the Socket.IO connect and the auth
            auth = {"user": self.client.user_id, "token": self.client.session_key}
            ws.send("40" + json.dumps(auth))
        elif text == "2":  # Engine.IO ping from the server
            ws.send("3")
        elif text.startswith("44"):  # connect_error
            print(f"[FEED] Breeze refused the socket: {text[2:200]}")
        elif text.startswith("40"):  # connected: join every quote and depth token
            tokens = []
            for v in self.token_to_info.values():
                tokens += [f"4.1!{v['token']}", f"4.2!{v['token']}"]
            for chunk in batches(tokens, SUB_BATCH * 2):
                ws.send("42" + json.dumps(["join", chunk]))
                time.sleep(config.BATCH_DELAY_SEC)
            self.mark_open()
        elif text.startswith("42"):
            event = json.loads(text[2:])
            if isinstance(event, list) and len(event) >= 2 and event[0] == "stock":
                self._on_stock(event[1])
        elif text.startswith("41"):  # server-side disconnect
            print("[FEED] Breeze socket disconnected by the server")
            self._opened.clear()

    def _on_stock(self, d):
        ts = time.time()
        if not self.in_market(ts) or not isinstance(d, list) or not d or not isinstance(d[0], str) or "!" not in d[0]:
            return
        kind, token = d[0].split("!", 1)
        key = self._by_token.get(token)
        if key is None:
            return
        info = self.token_to_info[key]
        if kind.endswith(".1"):
            q = parse_quote(d)
            new = {"ltp": q["ltp"], "cum_vol": q.get("cum_vol"), "atp": q["atp"], "best_bid": q["best_bid"],
                   "best_ask": q["best_ask"], "oi": q.get("oi") if info["segment"] == "FUT" else 0,
                   "prev_close": q.get("prev_close"), "day_high": q["day_high"], "day_low": q["day_low"]}
            extras = {"last_traded_qty": q.get("ltq"), "upper_circuit": q.get("upper"), "lower_circuit": q.get("lower")}
            self.emit_tick(key, info, ts, new, extras)
        elif kind.endswith(".2"):
            ets, bids, asks = parse_depth(d)
            if not bids and not asks:
                return
            new = {"ltp": None, "cum_vol": None, "atp": None, "best_bid": bids[0]["price"] if bids else 0.0,
                   "best_ask": asks[0]["price"] if asks else 0.0, "oi": None, "prev_close": None,
                   "day_high": None, "day_low": None}
            depth = functools.partial(
                make_depth, receive_ts=ts, exchange_ts=ets, segment=info["segment"], symbol=info["symbol"],
                token=info["token"], sequence_number=None, bids=bids, asks=asks,
            )
            self.emit_tick(key, info, ts, new, None, depth)


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "login":
        raise SystemExit(cmd_login(sys.argv[2:]))
    run_recorder("ICICI", "ICICI", get_authenticated_client, symbol_maps, FullDepthICICIFeed)


if __name__ == "__main__":
    main()
