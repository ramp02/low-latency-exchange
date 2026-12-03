"""Binary order-entry protocol (see docs/PROTOCOL.md): encoding, decoding and TCP framing.

Every frame is ``[length: uint16][type: uint8][fields]`` with big-endian integers, where the length
counts the type byte and the fields.
"""
from __future__ import annotations

import struct
from dataclasses import dataclass
from enum import IntEnum
from typing import List, Union


class Side(IntEnum):
    BUY = 0
    SELL = 1

    @property
    def opposite(self) -> "Side":
        return Side.SELL if self is Side.BUY else Side.BUY

    @property
    def sign(self) -> int:
        """+1 for a buy, -1 for a sell: the direction a fill moves the position."""
        return 1 if self is Side.BUY else -1


class OrderType(IntEnum):
    LIMIT = 0
    MARKET = 1
    STOP_MARKET = 2
    STOP_LIMIT = 3


class TimeInForce(IntEnum):
    GTC = 0
    IOC = 1
    FOK = 2


class RejectReason(IntEnum):
    INVALID_ORDER = 0
    INVALID_QUANTITY = 1
    PRICE_OUT_OF_BAND = 2
    INVALID_STOP_PRICE = 3
    DUPLICATE_ORDER_ID = 4
    UNKNOWN_ORDER = 5
    NOT_MODIFIABLE = 6
    POOL_EXHAUSTED = 7
    RISK_MAX_QUANTITY = 8
    RISK_MAX_NOTIONAL = 9
    RISK_PRICE_COLLAR = 10
    RISK_POSITION_LIMIT = 11
    UNKNOWN_SYMBOL = 12
    INVALID_CLIENT_ORDER_ID = 13


class CancelReason(IntEnum):
    USER_REQUESTED = 0
    IOC_REMAINDER = 1
    FOK_NOT_FILLABLE = 2
    NO_LIQUIDITY = 3
    SELF_TRADE_PREVENTION = 4
    MASS_CANCEL = 5


# message types
LOGON, NEW_ORDER, CANCEL, MODIFY = 1, 2, 3, 4
LOGON_ACK, LOGON_REJECTED, ORDER_ACCEPTED, ORDER_REJECTED = 101, 102, 103, 104
FILL, ORDER_CANCELLED, ORDER_MODIFIED, STOP_TRIGGERED = 105, 106, 107, 108

MAX_FRAME_LENGTH = 256

_LOGON = struct.Struct(">Hbq")
_NEW_ORDER = struct.Struct(">Hbqibbbqqq")
_CANCEL = struct.Struct(">Hbqi")
_MODIFY = struct.Struct(">Hbqiqq")


def _frame(layout: struct.Struct, *fields) -> bytes:
    return layout.pack(layout.size - 2, *fields)


def encode_logon(client_id: int) -> bytes:
    return _frame(_LOGON, LOGON, client_id)


def encode_new_order(client_order_id: int, symbol: int, side: Side, order_type: OrderType,
                     tif: TimeInForce, price: int, quantity: int, stop_price: int = 0) -> bytes:
    return _frame(_NEW_ORDER, NEW_ORDER, client_order_id, symbol, side, order_type, tif,
                  price, stop_price, quantity)


def encode_cancel(client_order_id: int, symbol: int) -> bytes:
    return _frame(_CANCEL, CANCEL, client_order_id, symbol)


def encode_modify(client_order_id: int, symbol: int, price: int, quantity: int) -> bytes:
    return _frame(_MODIFY, MODIFY, client_order_id, symbol, price, quantity)


# ---------------------------------------------------------------------- exchange to client

@dataclass(frozen=True)
class LogonAck:
    client_id: int


@dataclass(frozen=True)
class LogonRejected:
    reason: int


@dataclass(frozen=True)
class Accepted:
    client_order_id: int
    symbol: int
    side: Side
    order_type: OrderType
    price: int
    quantity: int


@dataclass(frozen=True)
class Rejected:
    client_order_id: int
    symbol: int
    reason: RejectReason


@dataclass(frozen=True)
class Fill:
    client_order_id: int
    symbol: int
    trade_id: int
    side: Side
    price: int
    quantity: int
    maker: bool


@dataclass(frozen=True)
class Cancelled:
    client_order_id: int
    symbol: int
    remaining: int
    reason: CancelReason


@dataclass(frozen=True)
class Modified:
    client_order_id: int
    symbol: int
    price: int
    quantity: int


@dataclass(frozen=True)
class StopTriggered:
    client_order_id: int
    symbol: int


Message = Union[LogonAck, LogonRejected, Accepted, Rejected, Fill, Cancelled, Modified, StopTriggered]

_DECODERS = {
    LOGON_ACK: (struct.Struct(">q"), lambda f: LogonAck(*f)),
    LOGON_REJECTED: (struct.Struct(">b"), lambda f: LogonRejected(*f)),
    ORDER_ACCEPTED: (struct.Struct(">qibbqq"),
                     lambda f: Accepted(f[0], f[1], Side(f[2]), OrderType(f[3]), f[4], f[5])),
    ORDER_REJECTED: (struct.Struct(">qib"), lambda f: Rejected(f[0], f[1], RejectReason(f[2]))),
    FILL: (struct.Struct(">qiqbqqb"), lambda f: Fill(f[0], f[1], f[2], Side(f[3]), f[4], f[5], f[6] == 0)),
    ORDER_CANCELLED: (struct.Struct(">qiqb"), lambda f: Cancelled(f[0], f[1], f[2], CancelReason(f[3]))),
    ORDER_MODIFIED: (struct.Struct(">qiqq"), lambda f: Modified(*f)),
    STOP_TRIGGERED: (struct.Struct(">qi"), lambda f: StopTriggered(*f)),
}


class ProtocolError(Exception):
    pass


def decode(body: bytes) -> Message:
    """Decodes one frame body (type byte plus fields, without the length prefix)."""
    if not body:
        raise ProtocolError("empty frame")
    entry = _DECODERS.get(body[0])
    if entry is None:
        raise ProtocolError(f"unknown message type {body[0]}")
    layout, build = entry
    if len(body) - 1 != layout.size:
        raise ProtocolError(f"type {body[0]}: expected {layout.size} bytes of fields, got {len(body) - 1}")
    return build(layout.unpack_from(body, 1))


class FrameReader:
    """Splits a TCP byte stream into frames. One read may hold half a frame, or several."""

    def __init__(self) -> None:
        self._buffer = bytearray()

    def feed(self, data: bytes) -> List[bytes]:
        self._buffer += data
        frames = []
        while len(self._buffer) >= 2:
            length = int.from_bytes(self._buffer[:2], "big")
            if length == 0 or length > MAX_FRAME_LENGTH:
                raise ProtocolError(f"bad frame length {length}")
            if len(self._buffer) < 2 + length:
                break
            frames.append(bytes(self._buffer[2:2 + length]))
            del self._buffer[:2 + length]
        return frames
