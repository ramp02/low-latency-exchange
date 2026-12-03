package com.lowlatency.exchange.gateway;

import com.lowlatency.exchange.core.CancelReason;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.core.Side;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;

/**
 * Turns one instrument's engine events into protocol messages and sends each to the client that
 * owns the order (found from the order ID itself, see {@link OrderIds}). A trade produces two
 * messages: one fill for the taker and one for the maker.
 *
 * <p>Runs on the matching thread. Netty's {@code writeAndFlush} is thread-safe: it hands the write
 * to the connection's own I/O thread, so the matching thread never blocks on a slow client.
 */
final class OutboundRouter implements ExecutionListener {
    private final int symbolId;
    private final SessionRegistry sessions;

    OutboundRouter(int symbolId, SessionRegistry sessions) {
        this.symbolId = symbolId;
        this.sessions = sessions;
    }

    @Override
    public void onAccepted(long orderId, long clientId, Side side, OrderType type, long price, long quantity) {
        Channel ch = channelFor(orderId);
        if (ch == null) {
            return;
        }
        ByteBuf out = ch.alloc().buffer(1 + 8 + 4 + 2 + 16);
        out.writeByte(Protocol.ORDER_ACCEPTED);
        out.writeLong(OrderIds.clientOrderOf(orderId));
        out.writeInt(symbolId);
        out.writeByte(Protocol.code(side));
        out.writeByte(Protocol.code(type));
        out.writeLong(price);
        out.writeLong(quantity);
        ch.writeAndFlush(out, ch.voidPromise());
    }

    @Override
    public void onRejected(long orderId, RejectReason reason) {
        Channel ch = channelFor(orderId);
        if (ch == null) {
            return;
        }
        ByteBuf out = ch.alloc().buffer(1 + 8 + 4 + 1);
        out.writeByte(Protocol.ORDER_REJECTED);
        out.writeLong(OrderIds.clientOrderOf(orderId));
        out.writeInt(symbolId);
        out.writeByte(Protocol.code(reason));
        ch.writeAndFlush(out, ch.voidPromise());
    }

    @Override
    public void onTrade(long tradeId, long takerOrderId, long makerOrderId, Side takerSide, long price, long quantity) {
        sendFill(takerOrderId, tradeId, takerSide, price, quantity, Protocol.LIQUIDITY_TAKER);
        sendFill(makerOrderId, tradeId, takerSide.opposite(), price, quantity, Protocol.LIQUIDITY_MAKER);
    }

    private void sendFill(long orderId, long tradeId, Side side, long price, long quantity, byte liquidity) {
        Channel ch = channelFor(orderId);
        if (ch == null) {
            return;
        }
        ByteBuf out = ch.alloc().buffer(1 + 8 + 4 + 8 + 1 + 16 + 1);
        out.writeByte(Protocol.FILL);
        out.writeLong(OrderIds.clientOrderOf(orderId));
        out.writeInt(symbolId);
        out.writeLong(tradeId);
        out.writeByte(Protocol.code(side));
        out.writeLong(price);
        out.writeLong(quantity);
        out.writeByte(liquidity);
        ch.writeAndFlush(out, ch.voidPromise());
    }

    @Override
    public void onCancelled(long orderId, long remainingQuantity, CancelReason reason) {
        Channel ch = channelFor(orderId);
        if (ch == null) {
            return;
        }
        ByteBuf out = ch.alloc().buffer(1 + 8 + 4 + 8 + 1);
        out.writeByte(Protocol.ORDER_CANCELLED);
        out.writeLong(OrderIds.clientOrderOf(orderId));
        out.writeInt(symbolId);
        out.writeLong(remainingQuantity);
        out.writeByte(Protocol.code(reason));
        ch.writeAndFlush(out, ch.voidPromise());
    }

    @Override
    public void onModified(long orderId, long newPrice, long newQuantity) {
        Channel ch = channelFor(orderId);
        if (ch == null) {
            return;
        }
        ByteBuf out = ch.alloc().buffer(1 + 8 + 4 + 16);
        out.writeByte(Protocol.ORDER_MODIFIED);
        out.writeLong(OrderIds.clientOrderOf(orderId));
        out.writeInt(symbolId);
        out.writeLong(newPrice);
        out.writeLong(newQuantity);
        ch.writeAndFlush(out, ch.voidPromise());
    }

    @Override
    public void onStopTriggered(long orderId) {
        Channel ch = channelFor(orderId);
        if (ch == null) {
            return;
        }
        ByteBuf out = ch.alloc().buffer(1 + 8 + 4);
        out.writeByte(Protocol.STOP_TRIGGERED);
        out.writeLong(OrderIds.clientOrderOf(orderId));
        out.writeInt(symbolId);
        ch.writeAndFlush(out, ch.voidPromise());
    }

    /** The owner's connection, or null if they are not connected (the event is then dropped). */
    private Channel channelFor(long orderId) {
        Channel ch = sessions.channelOf(OrderIds.clientOf(orderId));
        return ch != null && ch.isActive() ? ch : null;
    }
}
