package com.lowlatency.exchange.gateway;

import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.pipeline.Exchange;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;

/**
 * One instance per TCP connection. Decodes client messages and publishes them to the exchange.
 *
 * <p>Session rules:
 * <ul>
 *   <li>The first message must be LOGON; anything else closes the connection.</li>
 *   <li>A client ID can only have one connection at a time.</li>
 *   <li>Malformed or unknown messages close the connection: a client that breaks the protocol
 *       cannot be trusted to have meant any of its orders.</li>
 *   <li>When the connection drops, all of the client's orders are cancelled
 *       (cancel-on-disconnect), so nobody is left with orders they can no longer manage.</li>
 * </ul>
 */
final class SessionHandler extends SimpleChannelInboundHandler<ByteBuf> {
    private final Exchange exchange;
    private final SessionRegistry sessions;
    private long clientId;

    SessionHandler(Exchange exchange, SessionRegistry sessions) {
        this.exchange = exchange;
        this.sessions = sessions;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ByteBuf frame) {
        int length = frame.readableBytes();
        byte type = frame.readByte();
        switch (type) {
            case Protocol.LOGON -> {
                if (length != Protocol.LOGON_LENGTH) {
                    ctx.close();
                    return;
                }
                logon(ctx, frame.readLong());
            }
            case Protocol.NEW_ORDER -> {
                if (clientId == 0 || length != Protocol.NEW_ORDER_LENGTH) {
                    ctx.close();
                    return;
                }
                long clientOrderId = frame.readLong();
                int symbolId = frame.readInt();
                byte side = frame.readByte();
                byte orderType = frame.readByte();
                byte tif = frame.readByte();
                long price = frame.readLong();
                long stopPrice = frame.readLong();
                long quantity = frame.readLong();
                if (refused(ctx, clientOrderId, symbolId)) {
                    return;
                }
                exchange.submitOrder(symbolId, OrderIds.internal(clientId, clientOrderId), clientId,
                        Protocol.side(side), Protocol.orderType(orderType), Protocol.timeInForce(tif),
                        price, stopPrice, quantity);
            }
            case Protocol.CANCEL -> {
                if (clientId == 0 || length != Protocol.CANCEL_LENGTH) {
                    ctx.close();
                    return;
                }
                long clientOrderId = frame.readLong();
                int symbolId = frame.readInt();
                if (refused(ctx, clientOrderId, symbolId)) {
                    return;
                }
                exchange.cancel(symbolId, OrderIds.internal(clientId, clientOrderId));
            }
            case Protocol.MODIFY -> {
                if (clientId == 0 || length != Protocol.MODIFY_LENGTH) {
                    ctx.close();
                    return;
                }
                long clientOrderId = frame.readLong();
                int symbolId = frame.readInt();
                long price = frame.readLong();
                long quantity = frame.readLong();
                if (refused(ctx, clientOrderId, symbolId)) {
                    return;
                }
                exchange.modify(symbolId, OrderIds.internal(clientId, clientOrderId), price, quantity);
            }
            default -> ctx.close();
        }
    }

    private void logon(ChannelHandlerContext ctx, long requestedId) {
        byte problem = 0;
        if (clientId != 0) {
            problem = Protocol.LOGON_ALREADY_LOGGED_ON;
        } else if (!OrderIds.validClientId(requestedId)) {
            problem = Protocol.LOGON_INVALID_CLIENT_ID;
        } else if (!sessions.register(requestedId, ctx.channel())) {
            problem = Protocol.LOGON_ALREADY_CONNECTED;
        }
        if (problem != 0) {
            ByteBuf out = ctx.alloc().buffer(2);
            out.writeByte(Protocol.LOGON_REJECTED);
            out.writeByte(problem);
            ctx.writeAndFlush(out).addListener(ChannelFutureListener.CLOSE);
            return;
        }
        clientId = requestedId;
        ByteBuf out = ctx.alloc().buffer(9);
        out.writeByte(Protocol.LOGON_ACK);
        out.writeLong(clientId);
        ctx.writeAndFlush(out);
    }

    /** Checks that never need the engine, answered straight from the network thread. */
    private boolean refused(ChannelHandlerContext ctx, long clientOrderId, int symbolId) {
        RejectReason reason = null;
        if (!OrderIds.validClientOrderId(clientOrderId)) {
            reason = RejectReason.INVALID_CLIENT_ORDER_ID;
        } else if (symbolId < 0 || symbolId >= exchange.symbolCount()) {
            reason = RejectReason.UNKNOWN_SYMBOL;
        }
        if (reason == null) {
            return false;
        }
        ByteBuf out = ctx.alloc().buffer(14);
        out.writeByte(Protocol.ORDER_REJECTED);
        out.writeLong(clientOrderId);
        out.writeInt(symbolId);
        out.writeByte(Protocol.code(reason));
        ctx.writeAndFlush(out);
        return true;
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (clientId != 0) {
            // Publish the mass cancel BEFORE releasing the client ID. A reconnect can only log on
            // after the release, so its first order is guaranteed to be sequenced after the cancel.
            try {
                exchange.cancelAll(clientId);
            } catch (IllegalStateException exchangeStopped) {
                // Shutting down: the journal already holds everything, nothing left to cancel live.
            }
            sessions.unregister(clientId, ctx.channel());
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        ctx.close();
    }
}
