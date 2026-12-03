package com.lowlatency.exchange.gateway.client;

import com.lowlatency.exchange.core.OrderType;
import com.lowlatency.exchange.core.Side;
import com.lowlatency.exchange.core.TimeInForce;
import com.lowlatency.exchange.gateway.Protocol;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.time.Duration;

/**
 * A simple blocking client for the order-entry protocol. Writes are thread-safe; reads should come
 * from one thread.
 */
public final class GatewayClient implements AutoCloseable {
    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;
    private boolean autoFlush = true;

    public GatewayClient(String host, int port) throws IOException {
        socket = new Socket(host, port);
        socket.setTcpNoDelay(true);
        in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
    }

    public synchronized void logon(long clientId) throws IOException {
        out.writeShort(Protocol.LOGON_LENGTH);
        out.writeByte(Protocol.LOGON);
        out.writeLong(clientId);
        out.flush();
    }

    public synchronized void newOrder(long clientOrderId, int symbolId, Side side, OrderType type, TimeInForce tif,
                                      long price, long stopPrice, long quantity) throws IOException {
        out.writeShort(Protocol.NEW_ORDER_LENGTH);
        out.writeByte(Protocol.NEW_ORDER);
        out.writeLong(clientOrderId);
        out.writeInt(symbolId);
        out.writeByte(Protocol.code(side));
        out.writeByte(Protocol.code(type));
        out.writeByte(Protocol.code(tif));
        out.writeLong(price);
        out.writeLong(stopPrice);
        out.writeLong(quantity);
        flushIfAuto();
    }

    /** Shorthand for a good-till-cancelled limit order. */
    public void limit(long clientOrderId, int symbolId, Side side, long price, long quantity) throws IOException {
        newOrder(clientOrderId, symbolId, side, OrderType.LIMIT, TimeInForce.GTC, price, 0, quantity);
    }

    public synchronized void cancel(long clientOrderId, int symbolId) throws IOException {
        out.writeShort(Protocol.CANCEL_LENGTH);
        out.writeByte(Protocol.CANCEL);
        out.writeLong(clientOrderId);
        out.writeInt(symbolId);
        flushIfAuto();
    }

    public synchronized void modify(long clientOrderId, int symbolId, long price, long quantity) throws IOException {
        out.writeShort(Protocol.MODIFY_LENGTH);
        out.writeByte(Protocol.MODIFY);
        out.writeLong(clientOrderId);
        out.writeInt(symbolId);
        out.writeLong(price);
        out.writeLong(quantity);
        flushIfAuto();
    }

    /**
     * With auto-flush on (the default) every order is sent at once. Turn it off to queue several
     * orders and send them together with {@link #flush()}: one system call instead of one per order.
     */
    public synchronized void setAutoFlush(boolean autoFlush) {
        this.autoFlush = autoFlush;
    }

    /** Sends everything queued. */
    public synchronized void flush() throws IOException {
        out.flush();
    }

    private void flushIfAuto() throws IOException {
        if (autoFlush) {
            out.flush();
        }
    }

    /** Sends arbitrary bytes, for testing how the gateway handles bad input. */
    public synchronized void sendRaw(byte[] bytes) throws IOException {
        out.write(bytes);
        out.flush();
    }

    /** Waits up to {@code timeout} for the next message; returns null on timeout. */
    public GatewayMessage read(Duration timeout) throws IOException {
        socket.setSoTimeout((int) Math.max(1, timeout.toMillis()));
        try {
            return read();
        } catch (SocketTimeoutException e) {
            return null;
        }
    }

    /** Blocks until the next message arrives. Throws EOFException if the exchange closes the connection. */
    public GatewayMessage read() throws IOException {
        int length = in.readUnsignedShort();
        byte type = in.readByte();
        GatewayMessage message = switch (type) {
            case Protocol.LOGON_ACK -> new GatewayMessage.LogonAck(in.readLong());
            case Protocol.LOGON_REJECTED -> new GatewayMessage.LogonRejected(in.readByte());
            case Protocol.ORDER_ACCEPTED -> new GatewayMessage.Accepted(in.readLong(), in.readInt(),
                    Protocol.side(in.readByte()), Protocol.orderType(in.readByte()), in.readLong(), in.readLong());
            case Protocol.ORDER_REJECTED -> new GatewayMessage.Rejected(in.readLong(), in.readInt(),
                    Protocol.rejectReason(in.readByte()));
            case Protocol.FILL -> new GatewayMessage.Fill(in.readLong(), in.readInt(), in.readLong(),
                    Protocol.side(in.readByte()), in.readLong(), in.readLong(), in.readByte() == Protocol.LIQUIDITY_MAKER);
            case Protocol.ORDER_CANCELLED -> new GatewayMessage.Cancelled(in.readLong(), in.readInt(), in.readLong(),
                    Protocol.cancelReason(in.readByte()));
            case Protocol.ORDER_MODIFIED -> new GatewayMessage.Modified(in.readLong(), in.readInt(), in.readLong(),
                    in.readLong());
            case Protocol.STOP_TRIGGERED -> new GatewayMessage.StopTriggered(in.readLong(), in.readInt());
            default -> {
                in.skipNBytes(length - 1);
                throw new IOException("unknown message type " + type);
            }
        };
        return message;
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
