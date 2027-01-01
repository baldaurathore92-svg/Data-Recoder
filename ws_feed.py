"""A BrokerFeed on a websocket-client socket thread, shared by the Upstox, Zerodha and ICICI recorders.

The subclass gives the URL, headers and what to send once the socket is open, and handles each text
or binary frame. Everything else is BrokerFeed's: the watchdog does every reconnect, a bad packet is
counted and skipped, and a full queue stops the recorder. The SDK-free design keeps the hash-locked
requirements unchanged: only websocket-client and requests are used.
"""

from __future__ import annotations

import ssl
import threading
import time

import certifi
import websocket

from recorder_common import BrokerFeed

OPEN_TIMEOUT_SEC = 30  # connect plus every subscription
PING_SEC = 20  # WebSocket-level keep-alive


class WebSocketFeed(BrokerFeed):
    """One WebSocket on its own thread. Subclass hooks: _url(), _headers(), _subscribe(ws), _on_binary(data), _on_text(text)."""

    def __init__(self, client, token_to_info, tick_queue):
        super().__init__(client, token_to_info, tick_queue)
        self._ws = None
        self._ws_thread = None
        self._on_ready = None
        self._opened = threading.Event()

    # Hooks.

    def _url(self) -> str:
        raise NotImplementedError

    def _headers(self) -> dict:
        return {}

    def _subscribe(self, ws) -> None:
        """Send the subscriptions on the socket thread; raise to fail the connect."""
        raise NotImplementedError

    def _on_binary(self, data: bytes) -> None:
        pass

    def _on_text(self, text: str) -> None:
        pass

    def _ready_on_open(self) -> bool:
        """True when the socket counts as connected once _subscribe returns (ICICI waits for its own ack)."""
        return True

    # Socket handling.

    def _connect(self, on_ready=None):
        self._opened.clear()
        self._on_ready = on_ready
        url, headers = self._url(), self._headers()
        ws = websocket.WebSocketApp(
            url,
            header=[f"{k}: {v}" for k, v in headers.items()],
            on_open=lambda w: self._handle_open(w),
            on_data=lambda w, data, dtype, cont: self._handle_data(w, data, dtype),
            on_error=lambda w, err: print(f"[FEED] WebSocket error: {err}"),
            on_close=lambda *a: None,
        )
        self._ws = ws
        self._ws_thread = threading.Thread(target=self._run, args=(ws,), name="feed-ws", daemon=True)
        self._ws_thread.start()
        if not self._opened.wait(OPEN_TIMEOUT_SEC):
            raise ConnectionError(f"{self.BROKER} feed not open/subscribed within {OPEN_TIMEOUT_SEC}s")

    @staticmethod
    def _run(ws):
        """Run the socket with a verified TLS certificate chain and hostname."""
        try:
            ws.run_forever(
                sslopt={"cert_reqs": ssl.CERT_REQUIRED, "check_hostname": True, "ca_certs": certifi.where()},
                ping_interval=PING_SEC,
                ping_timeout=10,
            )
        except Exception as e:
            print(f"[FEED] Socket thread ended: {e!r}")

    def _handle_open(self, ws):
        if ws is not self._ws:
            return  # late open of a replaced socket
        try:
            if self._on_ready:
                self._on_ready()  # RECONNECT before the first subscription goes out
            self._subscribe(ws)
            if ws is not self._ws:
                return
            if self._ready_on_open():
                self.mark_open()
        except Exception as e:
            print(f"[FEED] Subscribe failed: {e!r}")
            if self._on_ready:
                self._mark_down(time.time())  # close the RECONNECT with a DISCONNECT

    def mark_open(self) -> None:
        self._connected_at = time.time()
        self._opened.set()
        print(f"[FEED] Connected, subscribed {len(self.token_to_info)} tokens ({self.BROKER})")

    def _handle_data(self, ws, data, dtype):
        if ws is not self._ws:
            return
        if dtype == websocket.ABNF.OPCODE_BINARY:
            self.handle_packet(lambda: self._on_binary(data), detail=f" ({len(data)} bytes)")
        elif dtype == websocket.ABNF.OPCODE_TEXT:
            text = data.decode("utf-8", "replace") if isinstance(data, bytes) else data
            self.handle_packet(lambda: self._on_text(text), detail=" (text)")

    def send_text(self, ws, text: str) -> None:
        ws.send(text)

    def send_binary(self, ws, payload: bytes) -> None:
        ws.send(payload, opcode=websocket.ABNF.OPCODE_BINARY)

    def _is_dead(self):
        return self._ws_thread is None or not self._ws_thread.is_alive() or not self._opened.is_set()

    def _close_ws(self):
        ws, t = self._ws, self._ws_thread
        self._ws, self._ws_thread = None, None
        if ws is not None:
            try:
                ws.close()
            except Exception as e:
                print(f"[FEED] Close error: {e}")
        if t is not None:
            t.join(timeout=5)


def batches(items, size):
    """Consecutive slices of `items` of at most `size`."""
    items = list(items)
    for i in range(0, len(items), max(1, size)):
        yield items[i : i + size]
