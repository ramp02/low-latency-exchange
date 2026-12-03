"""Order-entry client: one TCP session that sends orders and tracks their state, position and cash."""
from __future__ import annotations

import itertools
import socket
import threading
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

from . import protocol as p


@dataclass
class Order:
    client_order_id: int
    symbol: int
    side: p.Side
    price: int
    quantity: int          # remaining open quantity
    tif: p.TimeInForce
    status: str = "pending"  # pending -> open -> filled / cancelled / rejected

    @property
    def is_live(self) -> bool:
        return self.status in ("pending", "open")


class OrderClient:
    """
    A trading session. Sends are thread-safe; a background thread reads the exchange's replies and
    updates the local view (orders, positions, cash) before passing each message to listeners.

    Position and cash are tracked from fills only, the same way the exchange's ledger does, so the
    two can be compared exactly.
    """

    def __init__(self, host: str, port: int, client_id: int) -> None:
        self.host = host
        self.port = port
        self.client_id = client_id
        self._sock: Optional[socket.socket] = None
        self._send_lock = threading.Lock()
        self._state_lock = threading.RLock()
        self._ids = itertools.count(1)
        self._listeners: List[Callable[[p.Message], None]] = []
        self._reader: Optional[threading.Thread] = None
        self.connected = threading.Event()
        self.closed = threading.Event()

        self.orders: Dict[int, Order] = {}
        self.positions: Dict[int, int] = defaultdict(int)
        self.cash: int = 0                  # ticks x quantity: + when selling, - when buying
        self.volume: int = 0
        self.fill_count: int = 0
        self.rejects: Counter = Counter()

    # ------------------------------------------------------------------ connection

    def connect(self, timeout: float = 5.0) -> "OrderClient":
        sock = socket.create_connection((self.host, self.port), timeout=timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.sendall(p.encode_logon(self.client_id))
        reader = p.FrameReader()
        first: Optional[p.Message] = None
        while first is None:
            data = sock.recv(4096)
            if not data:
                raise ConnectionError("exchange closed the connection during logon")
            frames = reader.feed(data)
            if frames:
                first = p.decode(frames[0])
                for extra in frames[1:]:
                    self._handle(p.decode(extra))
        if not isinstance(first, p.LogonAck):
            sock.close()
            raise ConnectionError(f"logon refused: {first}")
        sock.settimeout(None)
        self._sock = sock
        self._reader = threading.Thread(target=self._read_loop, args=(reader,),
                                        name=f"client-{self.client_id}", daemon=True)
        self._reader.start()
        self.connected.set()
        return self

    def close(self) -> None:
        """Closes the session. The exchange cancels every open order of this client."""
        if self._sock is not None:
            try:
                self._sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self._sock.close()
        if self._reader is not None:
            self._reader.join(timeout=2)

    def add_listener(self, listener: Callable[[p.Message], None]) -> None:
        self._listeners.append(listener)

    # ------------------------------------------------------------------ orders

    def limit(self, symbol: int, side: p.Side, price: int, quantity: int,
              tif: p.TimeInForce = p.TimeInForce.GTC) -> int:
        return self._new(symbol, side, p.OrderType.LIMIT, tif, price, quantity)

    def ioc(self, symbol: int, side: p.Side, price: int, quantity: int) -> int:
        """Takes liquidity up to a limit price; whatever does not fill at once is cancelled."""
        return self._new(symbol, side, p.OrderType.LIMIT, p.TimeInForce.IOC, price, quantity)

    def market(self, symbol: int, side: p.Side, quantity: int) -> int:
        return self._new(symbol, side, p.OrderType.MARKET, p.TimeInForce.IOC, 0, quantity)

    def cancel(self, client_order_id: int) -> None:
        order = self.orders.get(client_order_id)
        if order is not None:
            self._send(p.encode_cancel(client_order_id, order.symbol))

    def cancel_all(self, symbol: Optional[int] = None) -> int:
        live = self.live_orders(symbol)
        for order in live:
            self._send(p.encode_cancel(order.client_order_id, order.symbol))
        return len(live)

    def modify(self, client_order_id: int, price: int, quantity: int) -> None:
        order = self.orders.get(client_order_id)
        if order is not None:
            self._send(p.encode_modify(client_order_id, order.symbol, price, quantity))

    def _new(self, symbol: int, side: p.Side, order_type: p.OrderType, tif: p.TimeInForce,
             price: int, quantity: int) -> int:
        cid = next(self._ids)
        with self._state_lock:
            self.orders[cid] = Order(cid, symbol, side, price, quantity, tif)
        self._send(p.encode_new_order(cid, symbol, side, order_type, tif, price, quantity))
        return cid

    def _send(self, frame: bytes) -> None:
        if self._sock is None:
            raise ConnectionError("not connected")
        with self._send_lock:
            self._sock.sendall(frame)

    # ------------------------------------------------------------------ local view

    def live_orders(self, symbol: Optional[int] = None) -> List[Order]:
        with self._state_lock:
            return [o for o in self.orders.values()
                    if o.is_live and (symbol is None or o.symbol == symbol)]

    def position(self, symbol: int) -> int:
        with self._state_lock:
            return self.positions[symbol]

    def pnl(self, marks: Dict[int, int]) -> int:
        """Cash plus every position valued at the given prices (ticks x quantity)."""
        with self._state_lock:
            return self.cash + sum(qty * marks.get(sym, 0) for sym, qty in self.positions.items())

    # ------------------------------------------------------------------ reading

    def _read_loop(self, reader: p.FrameReader) -> None:
        try:
            while True:
                data = self._sock.recv(65536)
                if not data:
                    break
                for body in reader.feed(data):
                    message = p.decode(body)
                    self._handle(message)
                    for listener in self._listeners:
                        listener(message)
        except OSError:
            pass
        finally:
            self.closed.set()

    def _handle(self, m: p.Message) -> None:
        """Applies one exchange message to the local view (also exposed as apply() for tests)."""
        with self._state_lock:
            order = self.orders.get(getattr(m, "client_order_id", -1))
            if isinstance(m, p.Accepted):
                if order is not None and order.status == "pending":
                    order.status = "open"
            elif isinstance(m, p.Rejected):
                self.rejects[m.reason] += 1
                if order is not None:
                    order.status = "rejected"
                    order.quantity = 0
            elif isinstance(m, p.Fill):
                self.positions[m.symbol] += m.side.sign * m.quantity
                self.cash -= m.side.sign * m.price * m.quantity
                self.volume += m.quantity
                self.fill_count += 1
                if order is not None:
                    order.quantity -= m.quantity
                    if order.quantity <= 0:
                        order.status = "filled"
            elif isinstance(m, p.Cancelled):
                if order is not None:
                    order.status = "cancelled"
                    order.quantity = 0
            elif isinstance(m, p.Modified):
                if order is not None:
                    order.price = m.price
                    order.quantity = m.quantity
            if order is not None and not order.is_live:
                del self.orders[order.client_order_id]   # finished orders are not kept, so memory stays flat

    apply = _handle
