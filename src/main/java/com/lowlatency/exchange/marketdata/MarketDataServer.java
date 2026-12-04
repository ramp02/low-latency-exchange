package com.lowlatency.exchange.marketdata;

import com.lowlatency.exchange.net.BindAddresses;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.util.concurrent.GlobalEventExecutor;
import io.netty.util.concurrent.ScheduledFuture;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Serves the live dashboard and its data over HTTP and WebSocket, on Netty.
 *
 * <pre>
 *  GET /                 the dashboard (single page, no external scripts)
 *  GET /api/symbols      symbol list
 *  GET /api/book/{id}    current top-of-book depth for a symbol
 *  GET /api/stats        session statistics for every symbol, plus publisher counters
 *  WS  /ws               snapshot on connect, then batched updates every 50 ms
 * </pre>
 *
 * Updates are pushed on a timer rather than per event: a busy market produces thousands of events
 * a second, but a browser only needs about 20 frames a second. Each push is one WebSocket frame
 * holding a JSON array of every change since the last one. Clients whose socket buffer is full are
 * skipped for that tick instead of letting memory grow without limit.
 */
public final class MarketDataServer implements AutoCloseable {
    private static final long BROADCAST_MILLIS = 50;

    private final MarketDataState state;
    private final LongSupplier droppedCounter;
    private final List<InetAddress> addresses;
    private final int requestedPort;
    private final byte[] dashboard;
    private final ChannelGroup clients = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    /** Orders "snapshot then join" against broadcasts, so a new client never sees an older update after its snapshot. */
    private final Object broadcastLock = new Object();
    private final Map<String, ApiRoute> routes = new LinkedHashMap<>();

    private EventLoopGroup acceptor;
    private EventLoopGroup workers;
    private List<Channel> serverChannels = List.of();
    private ScheduledFuture<?> broadcaster;

    /** A server that only programs on this machine can reach (see {@link BindAddresses}). */
    public MarketDataServer(MarketDataState state, LongSupplier droppedCounter, int port) {
        this(state, droppedCounter, BindAddresses.loopback(), port);
    }

    public MarketDataServer(MarketDataState state, LongSupplier droppedCounter, List<InetAddress> addresses, int port) {
        this.state = state;
        this.droppedCounter = droppedCounter;
        this.addresses = List.copyOf(addresses);
        this.requestedPort = port;
        this.dashboard = loadResource("/web/index.html");
    }

    /**
     * Adds an endpoint. A path ending in "/" matches every path under it. Call before {@link #start()}.
     */
    public MarketDataServer route(String path, ApiRoute route) {
        routes.put(path, route);
        return this;
    }

    public void start() throws InterruptedException {
        acceptor = new NioEventLoopGroup(1);
        workers = new NioEventLoopGroup(2);
        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(acceptor, workers)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(
                                new HttpServerCodec(),
                                new HttpObjectAggregator(64 * 1024),
                                new WebSocketServerProtocolHandler("/ws", null, true),
                                new HttpHandler(),
                                new WebSocketHandler());
                    }
                });
        try {
            serverChannels = BindAddresses.bind(bootstrap, addresses, requestedPort);
        } catch (Exception e) {     // the port taken, say: let the event loops go too
            close();
            throw e;
        }
        broadcaster = workers.next().scheduleAtFixedRate(this::broadcast,
                BROADCAST_MILLIS, BROADCAST_MILLIS, TimeUnit.MILLISECONDS);
    }

    public int port() {
        return listening().get(0).getPort();
    }

    /** Every address and port it accepts connections on. */
    public List<InetSocketAddress> listening() {
        return serverChannels.stream().map(channel -> (InetSocketAddress) channel.localAddress()).toList();
    }

    public int connectedClients() {
        return clients.size();
    }

    private void broadcast() {
        try {
            synchronized (broadcastLock) {
                List<String> updates = state.drainUpdates();
                if (updates.isEmpty() || clients.isEmpty()) {
                    return;
                }
                clients.writeAndFlush(new TextWebSocketFrame(jsonArray(updates)), Channel::isWritable);
            }
        } catch (RuntimeException e) {
            // never let one bad tick cancel the schedule
            e.printStackTrace();
        }
    }

    private void join(Channel channel) {
        synchronized (broadcastLock) {
            channel.writeAndFlush(new TextWebSocketFrame(jsonArray(state.snapshotMessages())));
            clients.add(channel);
        }
    }

    private static String jsonArray(List<String> messages) {
        int size = 2;
        for (String m : messages) {
            size += m.length() + 1;
        }
        StringBuilder b = new StringBuilder(size).append('[');
        for (int i = 0; i < messages.size(); i++) {
            if (i > 0) {
                b.append(',');
            }
            b.append(messages.get(i));
        }
        return b.append(']').toString();
    }

    @Override
    public void close() throws InterruptedException {
        if (broadcaster != null) {
            broadcaster.cancel(false);
        }
        clients.close().awaitUninterruptibly();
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

    private static byte[] loadResource(String path) {
        try (InputStream in = MarketDataServer.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("missing resource " + path);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ------------------------------------------------------------------ handlers

    /** Plain HTTP requests. WebSocket upgrades on /ws are consumed earlier by the protocol handler. */
    private final class HttpHandler extends SimpleChannelInboundHandler<FullHttpRequest> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
            if (!request.decoderResult().isSuccess()) {
                respond(ctx, request, HttpResponseStatus.BAD_REQUEST, "text/plain", bytes("bad request"));
                return;
            }
            QueryStringDecoder uri = new QueryStringDecoder(request.uri());
            String path = uri.path();
            ApiRoute route = findRoute(path);
            if (route != null) {
                ApiRoute.Response response;
                try {
                    response = route.handle(request.method().name(), path, uri.parameters());
                } catch (Exception e) {
                    response = ApiRoute.Response.error(500, String.valueOf(e.getMessage()));
                }
                respond(ctx, request, HttpResponseStatus.valueOf(response.status()), "application/json",
                        bytes(response.json()));
                return;
            }
            if (request.method() != HttpMethod.GET) {
                respond(ctx, request, HttpResponseStatus.METHOD_NOT_ALLOWED, "text/plain", bytes("GET only"));
                return;
            }
            if (path.equals("/") || path.equals("/index.html")) {
                respond(ctx, request, HttpResponseStatus.OK, "text/html; charset=utf-8", dashboard);
            } else if (path.equals("/api/symbols")) {
                json(ctx, request, state.symbolsJson());
            } else if (path.equals("/api/stats")) {
                json(ctx, request, statsJson());
            } else if (path.startsWith("/api/book/")) {
                int symbolId = parseSymbol(path.substring("/api/book/".length()));
                if (symbolId < 0) {
                    respond(ctx, request, HttpResponseStatus.NOT_FOUND, "application/json",
                            bytes("{\"error\":\"unknown symbol\"}"));
                } else {
                    json(ctx, request, state.bookJson(symbolId));
                }
            } else {
                respond(ctx, request, HttpResponseStatus.NOT_FOUND, "text/plain", bytes("not found"));
            }
        }

        private ApiRoute findRoute(String path) {
            ApiRoute exact = routes.get(path);
            if (exact != null) {
                return exact;
            }
            for (Map.Entry<String, ApiRoute> e : routes.entrySet()) {
                if (e.getKey().endsWith("/") && path.startsWith(e.getKey())) {
                    return e.getValue();
                }
            }
            return null;
        }

        private int parseSymbol(String text) {
            try {
                int id = Integer.parseInt(text);
                return id >= 0 && id < state.symbolCount() ? id : -1;
            } catch (NumberFormatException e) {
                return -1;
            }
        }

        private String statsJson() {
            StringBuilder b = new StringBuilder("{\"droppedUpdates\":").append(droppedCounter.getAsLong())
                    .append(",\"clients\":").append(clients.size()).append(",\"symbols\":[");
            for (int i = 0; i < state.symbolCount(); i++) {
                if (i > 0) {
                    b.append(',');
                }
                b.append(state.statsJson(i));
            }
            return b.append("]}").toString();
        }

        private void json(ChannelHandlerContext ctx, FullHttpRequest request, String body) {
            respond(ctx, request, HttpResponseStatus.OK, "application/json", bytes(body));
        }

        private void respond(ChannelHandlerContext ctx, FullHttpRequest request, HttpResponseStatus status,
                             String contentType, byte[] body) {
            ByteBuf content = Unpooled.wrappedBuffer(body);
            FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, content);
            response.headers()
                    .set(HttpHeaderNames.CONTENT_TYPE, contentType)
                    .set(HttpHeaderNames.CACHE_CONTROL, "no-store")
                    .setInt(HttpHeaderNames.CONTENT_LENGTH, body.length);
            boolean keepAlive = HttpUtil.isKeepAlive(request) && status == HttpResponseStatus.OK;
            if (keepAlive) {
                response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
                ctx.writeAndFlush(response);
            } else {
                response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
            }
        }

        private byte[] bytes(String text) {
            return text.getBytes(StandardCharsets.UTF_8);
        }
    }

    /** Joins clients once their WebSocket handshake completes. Incoming frames are ignored. */
    private final class WebSocketHandler extends SimpleChannelInboundHandler<WebSocketFrame> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, WebSocketFrame frame) {
            // read-only feed
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext ctx, Object event) throws Exception {
            if (event instanceof WebSocketServerProtocolHandler.HandshakeComplete) {
                join(ctx.channel());
            } else {
                super.userEventTriggered(ctx, event);
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            ctx.close();
        }
    }
}
