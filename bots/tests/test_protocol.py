import struct
import unittest

from tradingbots import protocol as p


class EncodingTest(unittest.TestCase):

    def test_new_order_matches_the_spec_example(self):
        # docs/PROTOCOL.md: client buys 10 at 100 on symbol 0 with client order id 1
        expected = bytes.fromhex(
            "0028" "02" "0000000000000001" "00000000" "000000"
            "0000000000000064" "0000000000000000" "000000000000000a")
        frame = p.encode_new_order(1, 0, p.Side.BUY, p.OrderType.LIMIT, p.TimeInForce.GTC, 100, 10)
        self.assertEqual(expected, frame)

    def test_lengths_match_the_spec(self):
        self.assertEqual(2 + 9, len(p.encode_logon(7)))
        self.assertEqual(2 + 13, len(p.encode_cancel(1, 2)))
        self.assertEqual(2 + 29, len(p.encode_modify(1, 2, 100, 5)))
        for frame in (p.encode_logon(7), p.encode_cancel(1, 2), p.encode_modify(1, 2, 100, 5)):
            self.assertEqual(len(frame) - 2, int.from_bytes(frame[:2], "big"))


class DecodingTest(unittest.TestCase):

    def test_every_exchange_message(self):
        cases = [
            (struct.pack(">bq", 101, 7), p.LogonAck(7)),
            (struct.pack(">bb", 102, 2), p.LogonRejected(2)),
            (struct.pack(">bqibbqq", 103, 5, 1, 1, 0, 990, 30),
             p.Accepted(5, 1, p.Side.SELL, p.OrderType.LIMIT, 990, 30)),
            (struct.pack(">bqib", 104, 5, 1, 11), p.Rejected(5, 1, p.RejectReason.RISK_POSITION_LIMIT)),
            (struct.pack(">bqiqbqqb", 105, 5, 1, 77, 0, 990, 4, 0), p.Fill(5, 1, 77, p.Side.BUY, 990, 4, True)),
            (struct.pack(">bqiqbqqb", 105, 5, 1, 78, 1, 990, 4, 1), p.Fill(5, 1, 78, p.Side.SELL, 990, 4, False)),
            (struct.pack(">bqiqb", 106, 5, 1, 26, 1), p.Cancelled(5, 1, 26, p.CancelReason.IOC_REMAINDER)),
            (struct.pack(">bqiqq", 107, 5, 1, 991, 20), p.Modified(5, 1, 991, 20)),
            (struct.pack(">bqi", 108, 5, 1), p.StopTriggered(5, 1)),
        ]
        for body, expected in cases:
            with self.subTest(expected=expected):
                self.assertEqual(expected, p.decode(body))

    def test_wrong_length_and_unknown_type_are_errors(self):
        with self.assertRaises(p.ProtocolError):
            p.decode(struct.pack(">bq", 103, 1))
        with self.assertRaises(p.ProtocolError):
            p.decode(bytes([99]))
        with self.assertRaises(p.ProtocolError):
            p.decode(b"")


class FrameReaderTest(unittest.TestCase):

    def test_frames_split_and_joined_arbitrarily(self):
        frames = [p.encode_logon(1), p.encode_cancel(3, 0), p.encode_new_order(9, 2, p.Side.SELL, p.OrderType.MARKET,
                                                                               p.TimeInForce.IOC, 0, 5)]
        stream = b"".join(frames)
        for chunk in (1, 2, 3, 7, len(stream)):
            with self.subTest(chunk=chunk):
                reader = p.FrameReader()
                out = []
                for i in range(0, len(stream), chunk):
                    out += reader.feed(stream[i:i + chunk])
                self.assertEqual([f[2:] for f in frames], out)

    def test_bad_length_is_rejected(self):
        with self.assertRaises(p.ProtocolError):
            p.FrameReader().feed(b"\x00\x00")
        with self.assertRaises(p.ProtocolError):
            p.FrameReader().feed(b"\x01\x01")


if __name__ == "__main__":
    unittest.main()
