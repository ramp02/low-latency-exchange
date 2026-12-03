import json
import socket
import struct
import threading
import unittest

from tradingbots import marketdata as md


def unmask(frame: bytes) -> bytes:
    """Decodes a masked client frame with a payload under 126 bytes."""
    n = frame[1] & 0x7F
    key = frame[2:6]
    return bytes(b ^ key[i % 4] for i, b in enumerate(frame[6:6 + n]))


class FramingTest(unittest.TestCase):

    def test_accept_key_matches_the_rfc_example(self):
        self.assertEqual("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=", md.accept_key("dGhlIHNhbXBsZSBub25jZQ=="))

    def test_client_frames_are_masked(self):
        frame = md.encode_frame(md.OP_TEXT, b"hello")
        self.assertEqual(0x81, frame[0])
        self.assertEqual(0x80 | 5, frame[1])
        self.assertEqual(b"hello", unmask(frame))

    def test_extended_lengths(self):
        for size, marker, header in ((125, 125, 2), (126, 126, 4), (70_000, 127, 10)):
            with self.subTest(size=size):
                frame = md.encode_frame(md.OP_TEXT, b"x" * size, mask=False)
                self.assertEqual(marker, frame[1])
                self.assertEqual(header + size, len(frame))


class WebSocketReadTest(unittest.TestCase):
    """Drives the client with server-side bytes over a real socket pair."""

    def setUp(self):
        self.server, client = socket.socketpair()
        self.ws = md.WebSocket(client)

    def tearDown(self):
        self.server.close()
        self.ws._sock.close()

    def test_large_fragmented_message_and_ping(self):
        text = json.dumps([{"type": "x", "data": "y" * 100_000}]).encode()
        half = len(text) // 2
        payload = (md.encode_frame(md.OP_TEXT, text[:half], mask=False, fin=False)
                   + md.encode_frame(md.OP_PING, b"hb", mask=False)
                   + md.encode_frame(md.OP_CONTINUATION, text[half:], mask=False))
        threading.Thread(target=self.server.sendall, args=(payload,), daemon=True).start()
        self.assertEqual(text.decode(), self.ws.recv_message())
        pong = self.server.recv(64)
        self.assertEqual(0x80 | md.OP_PONG, pong[0])
        self.assertEqual(b"hb", unmask(pong))

    def test_close_frame_ends_the_stream(self):
        self.server.sendall(md.encode_frame(md.OP_CLOSE, struct.pack(">H", 1000), mask=False))
        with self.assertRaises(md.WebSocketClosed):
            self.ws.recv_message()


class FeedTest(unittest.TestCase):

    def setUp(self):
        self.feed = md.MarketDataFeed(tape_size=3)
        self.feed.apply({"type": "symbols", "decimals": 2, "candleMillis": 5000,
                         "symbols": [{"id": 0, "name": "ALPHA"}]})

    def test_book_is_replaced_and_mid_computed(self):
        self.feed.apply({"type": "book", "symbol": 0, "bids": [[99, 5]], "asks": [[101, 2], [102, 1]]})
        self.assertEqual(99, self.feed.best_bid(0))
        self.assertEqual(101, self.feed.best_ask(0))
        self.assertEqual(100, self.feed.mid(0))
        self.feed.apply({"type": "book", "symbol": 0, "bids": [], "asks": [[101, 2]]})
        self.assertIsNone(self.feed.mid(0))
        self.assertEqual({0: "ALPHA"}, self.feed.symbols)

    def test_trades_are_deduplicated_and_kept_oldest_first(self):
        trade = lambda i, px: {"id": i, "time": 0, "side": "BUY", "price": px, "qty": 1}
        self.feed.apply({"type": "trades", "symbol": 0, "trades": [trade(2, 101), trade(1, 100)]})
        self.feed.apply({"type": "trades", "symbol": 0, "trades": [trade(3, 102), trade(2, 101)]})
        self.assertEqual([1, 2, 3], [t["id"] for t in self.feed.recent_trades(0)])
        self.assertEqual(102, self.feed.last_price(0))
        self.feed.apply({"type": "trades", "symbol": 0, "trades": [trade(4, 103)]})
        self.assertEqual([2, 3, 4], [t["id"] for t in self.feed.recent_trades(0)])  # tape size 3

    def test_unknown_symbol_reads_are_empty(self):
        self.assertIsNone(self.feed.best_bid(9))
        self.assertIsNone(self.feed.last_price(9))
        self.assertEqual({}, self.feed.stats(9))


if __name__ == "__main__":
    unittest.main()
