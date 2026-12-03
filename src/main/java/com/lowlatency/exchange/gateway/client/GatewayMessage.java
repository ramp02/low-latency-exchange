package com.lowlatency.exchange.gateway.client;

import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;

/** Messages the exchange sends to a client, decoded. */
public sealed interface GatewayMessage {

    record LogonAck(long clientId) implements GatewayMessage {
    }

    record LogonRejected(byte reason) implements GatewayMessage {
    }

    record Accepted(long clientOrderId, int symbolId, Side side, OrderType type, long price, long quantity)
            implements GatewayMessage {
    }

    record Rejected(long clientOrderId, int symbolId, RejectReason reason) implements GatewayMessage {
    }

    record Fill(long clientOrderId, int symbolId, long tradeId, Side side, long price, long quantity, boolean maker)
            implements GatewayMessage {
    }

    record Cancelled(long clientOrderId, int symbolId, long remaining, CancelReason reason) implements GatewayMessage {
    }

    record Modified(long clientOrderId, int symbolId, long price, long quantity) implements GatewayMessage {
    }

    record StopTriggered(long clientOrderId, int symbolId) implements GatewayMessage {
    }
}
