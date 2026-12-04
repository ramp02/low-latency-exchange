package com.lowlatency.exchange.net;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

/**
 * Where the exchange's servers listen.
 *
 * <p>By default only programs on this machine can connect: the servers listen on the loopback
 * addresses, 127.0.0.1 and, where the machine has IPv6, ::1. Listening on both means a client
 * that resolves "localhost" to either connects at once (on Windows a refused first try costs about
 * a second). The order protocol has no passwords and no encryption, so anyone who can reach the
 * order port can log on and trade: listening on a network address takes a deliberate
 * {@code --bind}.
 */
public final class BindAddresses {
    private static final InetAddress IPV4_LOOPBACK = literal("127.0.0.1");
    private static final InetAddress IPV6_LOOPBACK = literal("::1");

    private BindAddresses() {
    }

    /** The loopback addresses this machine has: 127.0.0.1, and ::1 where it has IPv6. */
    public static List<InetAddress> loopback() {
        return onThisMachine(IPV6_LOOPBACK) ? List.of(IPV4_LOOPBACK, IPV6_LOOPBACK) : List.of(IPV4_LOOPBACK);
    }

    /** One address, by name or as a literal; 0.0.0.0 means every IPv4 interface and :: every interface. */
    public static List<InetAddress> of(String host) throws UnknownHostException {
        return List.of(InetAddress.getByName(host));
    }

    /** Whether every address is a loopback one, so that only this machine can connect. */
    public static boolean localOnly(List<InetAddress> addresses) {
        return addresses.stream().allMatch(InetAddress::isLoopbackAddress);
    }

    /**
     * Binds a server to each address, all on one port: the first bind may choose it (port 0) and
     * the others take the same one. Returns the server channels. If a bind fails, those already
     * made are closed before the failure is rethrown.
     */
    public static List<Channel> bind(ServerBootstrap bootstrap, List<InetAddress> addresses, int port)
            throws InterruptedException {
        if (addresses.isEmpty()) {
            throw new IllegalArgumentException("no address to listen on");
        }
        List<Channel> channels = new ArrayList<>();
        try {
            for (InetAddress address : addresses) {
                Channel channel = bootstrap.bind(address, port).sync().channel();
                channels.add(channel);
                port = ((InetSocketAddress) channel.localAddress()).getPort();
            }
            return List.copyOf(channels);
        } catch (Exception e) {     // sync() rethrows the bind's own failure, such as a BindException
            for (Channel channel : channels) {
                channel.close().syncUninterruptibly();
            }
            throw e;
        }
    }

    private static boolean onThisMachine(InetAddress address) {
        try {
            return NetworkInterface.getByInetAddress(address) != null;
        } catch (SocketException e) {
            return false;
        }
    }

    private static InetAddress literal(String address) {
        try {
            return InetAddress.getByName(address);      // a literal: no lookup is made
        } catch (UnknownHostException e) {
            throw new IllegalStateException(e);
        }
    }
}
