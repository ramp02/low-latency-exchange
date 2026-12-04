package com.lowlatency.exchange.gateway;

import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.net.BindAddresses;
import com.lowlatency.exchange.pipeline.Exchange;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

/**
 * TCP order-entry gateway built on Netty.
 *
 * <pre>
 *  client sockets
 *     |  [len][type][fields]
 *     v
 *  Netty I/O threads: frame decoder -> SessionHandler (logon, validation, decoding)
 *     |  exchange.submitOrder / cancel / modify  (lock-free publish into the ring buffer)
 *     v
 *  pipeline: sequencer + journal -> risk -> matching engine
 *     |  events
 *     v
 *  OutboundRouter: encode, look up the owner's connection, write (flushes combined)
 * </pre>
 *
 * Usage: build the {@link Exchange} with {@link #routers(SessionRegistry)} as its listener factory,
 * start it, then start the gateway. It listens on this machine's loopback addresses unless given
 * others (see {@link BindAddresses}): logon has no password, so a reachable port is an open one.
 */
public final class Gateway implements AutoCloseable {
    private final Exchange exchange;
    private final SessionRegistry sessions;
    private final List<InetAddress> addresses;
    private final int requestedPort;
    private final int ioThreads;
    private EventLoopGroup acceptor;
    private EventLoopGroup workers;
    private List<Channel> serverChannels = List.of();

    /** A gateway that only programs on this machine can reach. */
    public Gateway(Exchange exchange, SessionRegistry sessions, int port, int ioThreads) {
        this(exchange, sessions, BindAddresses.loopback(), port, ioThreads);
    }

    public Gateway(Exchange exchange, SessionRegistry sessions, List<InetAddress> addresses, int port, int ioThreads) {
        this.exchange = exchange;
        this.sessions = sessions;
        this.addresses = List.copyOf(addresses);
        this.requestedPort = port;
        this.ioThreads = ioThreads;
    }

    /** Listener factory that delivers each symbol's events to clients over their sessions. */
    public static IntFunction<ExecutionListener> routers(SessionRegistry sessions) {
        return symbolId -> new OutboundRouter(symbolId, sessions);
    }

    public void start() throws InterruptedException {
        acceptor = new NioEventLoopGroup(1);
        workers = new NioEventLoopGroup(ioThreads);
        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(acceptor, workers)
                .channel(NioServerSocketChannel.class)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(
                                new LengthFieldBasedFrameDecoder(Protocol.MAX_FRAME_LENGTH, 0, 2, 0, 2),
                                new LengthFieldPrepender(2),
                                new SessionHandler(exchange, sessions));
                    }
                });
        try {
            serverChannels = BindAddresses.bind(bootstrap, addresses, requestedPort);
        } catch (Exception e) {     // the port taken, say: let the event loops go too
            close();
            throw e;
        }
    }

    /** The port actually bound (useful when started with port 0). */
    public int port() {
        return listening().get(0).getPort();
    }

    /** Every address and port it accepts connections on. */
    public List<InetSocketAddress> listening() {
        return serverChannels.stream().map(channel -> (InetSocketAddress) channel.localAddress()).toList();
    }

    /** Stops accepting connections and closes existing ones. */
    @Override
    public void close() throws InterruptedException {
        for (Channel channel : serverChannels) {
            channel.close().sync();
        }
        if (workers != null) {
            workers.shutdownGracefully(0, 2, TimeUnit.SECONDS).sync();
        }
        if (acceptor != null) {
            acceptor.shutdownGracefully(0, 2, TimeUnit.SECONDS).sync();
        }
    }
}
