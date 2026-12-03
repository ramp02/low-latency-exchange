import unittest

from tradingbots import protocol as p
from tradingbots.client import Order, OrderClient


class OrderTrackingTest(unittest.TestCase):
    """Applies exchange messages to the client's local view without a network connection."""

    def setUp(self):
        self.client = OrderClient("localhost", 0, client_id=7)

    def track(self, cid, symbol=0, side=p.Side.BUY, price=100, qty=10):
        self.client.orders[cid] = Order(cid, symbol, side, price, qty, p.TimeInForce.GTC)

    def test_fills_move_position_and_cash(self):
        self.track(1, qty=10)
        self.client.apply(p.Accepted(1, 0, p.Side.BUY, p.OrderType.LIMIT, 100, 10))
        self.client.apply(p.Fill(1, 0, 1, p.Side.BUY, 100, 4, True))
        self.assertEqual(4, self.client.position(0))
        self.assertEqual(-400, self.client.cash)
        self.assertEqual(6, self.client.orders[1].quantity)
        self.assertEqual("open", self.client.orders[1].status)

        self.track(2, side=p.Side.SELL, price=110, qty=4)
        self.client.apply(p.Fill(2, 0, 2, p.Side.SELL, 110, 4, False))
        self.assertEqual(0, self.client.position(0))
        self.assertEqual(40, self.client.cash)
        self.assertEqual(40, self.client.pnl({0: 120}))
        self.assertEqual(2, self.client.fill_count)
        self.assertEqual(8, self.client.volume)
        self.assertNotIn(2, self.client.orders, "finished orders are dropped")

    def test_pnl_marks_open_positions(self):
        self.track(1, symbol=1, qty=5)
        self.client.apply(p.Fill(1, 1, 1, p.Side.BUY, 200, 5, False))
        self.assertEqual(-1_000, self.client.cash)
        self.assertEqual(50, self.client.pnl({1: 210}))

    def test_rejects_and_cancels_close_orders(self):
        self.track(1)
        self.track(2)
        self.client.apply(p.Rejected(1, 0, p.RejectReason.RISK_PRICE_COLLAR))
        self.client.apply(p.Cancelled(2, 0, 10, p.CancelReason.MASS_CANCEL))
        self.assertEqual([], self.client.live_orders())
        self.assertEqual(1, self.client.rejects[p.RejectReason.RISK_PRICE_COLLAR])

    def test_modify_updates_price_and_quantity(self):
        self.track(1)
        self.client.apply(p.Modified(1, 0, 101, 3))
        order = self.client.live_orders(0)[0]
        self.assertEqual((101, 3), (order.price, order.quantity))

    def test_messages_for_unknown_orders_are_harmless(self):
        self.client.apply(p.Cancelled(99, 0, 0, p.CancelReason.USER_REQUESTED))
        self.client.apply(p.Fill(98, 0, 5, p.Side.SELL, 100, 1, True))
        self.assertEqual(-1, self.client.position(0))


if __name__ == "__main__":
    unittest.main()
