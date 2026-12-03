"""Market data: a minimal WebSocket client (RFC 6455, standard library only) and a live book cache."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import struct
import threading
from collections import deque
from typing import Deque, Dict, List, Optional, Tuple

_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OP_CONTINUATION, OP_TEXT, OP_BINARY, OP_CLOSE, OP_PING, OP_PONG = 0x0, 0x1, 0x2, 0x8, 0x9, 0xA


def accept_key(key: str) -> str:
    """The Sec-WebSocket-Accept value a server must return for a given Sec-WebSocket-Key."""
    return base64.b64encode(hashlib.sha1((key + _GUID).encode()).digest()).decode()


def encode_frame(opcode: int, payload: bytes, mask: bool = True, fin: bool = True) -> bytes:
    """Client frames must be masked (RFC 6455 section 5.3); server frames must not be."""
    header = bytearray([(0x80 if fin else 0) | opcode])
    mask_bit = 0x80 if mask else 0
    n = len(payload)
    if n < 126:
        header.append(mask_bit | n)
    elif n < 1 << 16:
        header.append(mask_bit | 126)
        header += struct.pack(">H", n)
    else:
        header.append(mask_bit | 127)
        header += struct.pack(">Q", n)
    if not mask:
        return bytes(header) + payload
    key = os.urandom(4)
    return bytes(header) + key + bytes(b ^ key[i % 4] for i, b in enumerate(payload))


class WebSocketClosed(Exception):
    pass


class WebSocket:
    """Just enough WebSocket to read a server's feed: handshake, framing, fragments, ping/pong, close."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buffer = bytearray()

    @classmethod
    def connect(cls, host: str, port: int, path: str = "/ws", timeout: float = 5.0) -> "WebSocket":
        sock = socket.create_connection((host, port), timeout=timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        request = (f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\n"
                   f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n")
        sock.sendall(request.encode())
        ws = cls(sock)
        head = ws._read_until(b"\r\n\r\n").decode("latin-1")
        lines = head.split("\r\n")
        if not lines[0].startswith("HTTP/1.1 101"):
            sock.close()
            raise ConnectionError(f"WebSocket upgrade refused: {lines[0]}")
        headers = {k.strip().lower(): v.strip() for k, v in (l.split(":", 1) for l in lines[1:] if ":" in l)}
        if headers.get("sec-websocket-accept") != accept_key(key):
            sock.close()
            raise ConnectionError("bad Sec-WebSocket-Accept")
        sock.settimeout(None)
        return ws

    def recv_message(self) -> str:
        """Returns the next complete text message, answering pings along the way."""
        parts: List[bytes] = []
        while True:
            fin, opcode, payload = self._read_frame()
            if opcode == OP_PING:
                self._sock.sendall(encode_frame(OP_PONG, payload))
            elif opcode == OP_CLOSE:
                try:
                    self._sock.sendall(encode_frame(OP_CLOSE, payload[:2]))
                except OSError:
                    pass
                raise WebSocketClosed()
            elif opcode in (OP_TEXT, OP_BINARY, OP_CONTINUATION):
                parts.append(payload)
                if fin:
                    return b"".join(parts).decode("utf-8")

    def close(self) -> None:
        try:
            self._sock.sendall(encode_frame(OP_CLOSE, struct.pack(">H", 1000)))
        except OSError:
            pass
        self._sock.close()

    def _read_frame(self) -> Tuple[bool, int, bytes]:
        b0, b1 = self._read_exact(2)
        fin, opcode, masked, n = bool(b0 & 0x80), b0 & 0x0F, bool(b1 & 0x80), b1 & 0x7F
        if n == 126:
            n = struct.unpack(">H", self._read_exact(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", self._read_exact(8))[0]
        key = self._read_exact(4) if masked else None
        payload = self._read_exact(n)
        if key:
            payload = bytes(b ^ key[i % 4] for i, b in enumerate(payload))
        return fin, opcode, payload

    def _fill(self) -> None:
        data = self._sock.recv(65536)
        if not data:
            raise WebSocketClosed()
        self._buffer += data

    def _read_exact(self, n: int) -> bytes:
        while len(self._buffer) < n:
            self._fill()
        out = bytes(self._buffer[:n])
        del self._buffer[:n]
        return out

    def _read_until(self, marker: bytes) -> bytes:
        while marker not in self._buffer:
            self._fill()
        end = self._buffer.index(marker) + len(marker)
        out = bytes(self._buffer[:end])
        del self._buffer[:end]
        return out


class MarketDataFeed:
    """
    Keeps the latest book, trades and stats per symbol from the exchange's WebSocket feed.
    Bots read it from their own threads; every read takes a short lock.
    """

    def __init__(self, tape_size: int = 200) -> None:
        self.symbols: Dict[int, str] = {}
        self.decimals = 2
        self._books: Dict[int, Tuple[List[List[int]], List[List[int]]]] = {}
        self._tapes: Dict[int, Deque[dict]] = {}
        self._seen: Dict[int, set] = {}
        self._stats: Dict[int, dict] = {}
        self._tape_size = tape_size
        self._lock = threading.Lock()
        self.ready = threading.Event()
        self.messages = 0
        self._ws: Optional[WebSocket] = None
        self._thread: Optional[threading.Thread] = None

    # ------------------------------------------------------------------ connection

    def connect(self, host: str, port: int) -> "MarketDataFeed":
        self._ws = WebSocket.connect(host, port)
        self._thread = threading.Thread(target=self._run, name="market-data", daemon=True)
        self._thread.start()
        if not self.ready.wait(5):
            raise TimeoutError("no market data snapshot received")
        return self

    def close(self) -> None:
        if self._ws is not None:
            self._ws.close()

    def _run(self) -> None:
        try:
            while True:
                for message in json.loads(self._ws.recv_message()):
                    self.apply(message)
                self.ready.set()
        except (WebSocketClosed, OSError):
            pass

    # ------------------------------------------------------------------ updates

    def apply(self, m: dict) -> None:
        with self._lock:
            self.messages += 1
            kind, sym = m.get("type"), m.get("symbol")
            if kind == "symbols":
                self.decimals = m["decimals"]
                self.symbols = {s["id"]: s["name"] for s in m["symbols"]}
            elif kind == "book":
                self._books[sym] = (m["bids"], m["asks"])
            elif kind == "trades":
                tape = self._tapes.setdefault(sym, deque(maxlen=self._tape_size))
                seen = self._seen.setdefault(sym, set())
                for t in sorted(m["trades"], key=lambda t: t["id"]):
                    if t["id"] in seen:
                        continue
                    seen.add(t["id"])
                    if len(tape) == tape.maxlen:
                        seen.discard(tape[0]["id"])
                    tape.append(t)
            elif kind == "stats":
                self._stats[sym] = m

    # ------------------------------------------------------------------ reads

    def book(self, symbol: int) -> Tuple[List[List[int]], List[List[int]]]:
        with self._lock:
            return self._books.get(symbol, ([], []))

    def best_bid(self, symbol: int) -> Optional[int]:
        bids, _ = self.book(symbol)
        return bids[0][0] if bids else None

    def best_ask(self, symbol: int) -> Optional[int]:
        _, asks = self.book(symbol)
        return asks[0][0] if asks else None

    def mid(self, symbol: int) -> Optional[float]:
        bid, ask = self.best_bid(symbol), self.best_ask(symbol)
        if bid is not None and ask is not None:
            return (bid + ask) / 2
        return None

    def last_price(self, symbol: int) -> Optional[int]:
        with self._lock:
            tape = self._tapes.get(symbol)
            return tape[-1]["price"] if tape else None

    def recent_trades(self, symbol: int, n: int = 50) -> List[dict]:
        """Oldest first."""
        with self._lock:
            tape = self._tapes.get(symbol)
            return list(tape)[-n:] if tape else []

    def stats(self, symbol: int) -> dict:
        with self._lock:
            return dict(self._stats.get(symbol, {}))
