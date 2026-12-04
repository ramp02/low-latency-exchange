package com.lowlatency.exchange.net;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Where the servers listen. No test here listens on a network address: on Windows that would ask
 * about the firewall the first time the tests run.
 */
class BindAddressesTest {
    final EventLoopGroup group = new NioEventLoopGroup(1);
    List<Channel> channels = List.of();

    @AfterEach
    void stop() throws InterruptedException {
        for (Channel channel : channels) {
            channel.close().sync();
        }
        group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    }

    ServerBootstrap server() {
        return new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                    }
                });
    }

    int port() {
        return ((InetSocketAddress) channels.get(0).localAddress()).getPort();
    }

    @Test
    void byDefaultOnlyProgramsOnThisMachineCanConnect() throws Exception {
        channels = BindAddresses.bind(server(), BindAddresses.loopback(), 0);
        for (Channel channel : channels) {
            InetSocketAddress address = (InetSocketAddress) channel.localAddress();
            assertTrue(address.getAddress().isLoopbackAddress(), address.toString());
            assertEquals(port(), address.getPort());                          // one port for every address
            assertTrue(Reach.reachable(address.getAddress(), port()), "from this machine, " + address);
        }
        Optional<InetAddress> network = Reach.networkAddress();
        assumeTrue(network.isPresent(), "this machine has no network address to try");
        assertFalse(Reach.reachable(network.get(), port()), "from the network, " + network.get());
    }

    @Test
    void theLoopbackIsBothIpv4AndIpv6WhereTheMachineHasIt() throws Exception {
        List<InetAddress> loopback = BindAddresses.loopback();
        assertEquals(InetAddress.getByName("127.0.0.1"), loopback.get(0));
        InetAddress ipv6 = InetAddress.getByName("::1");
        assertEquals(NetworkInterface.getByInetAddress(ipv6) != null, loopback.contains(ipv6));
        assertTrue(BindAddresses.localOnly(loopback));
        assertFalse(BindAddresses.localOnly(BindAddresses.of("0.0.0.0")));
    }

    @Test
    void itListensOnlyOnTheAddressesGiven() throws Exception {
        InetAddress ipv6 = InetAddress.getByName("::1");
        assumeTrue(NetworkInterface.getByInetAddress(ipv6) != null, "this machine has no IPv6 loopback");
        channels = BindAddresses.bind(server(), BindAddresses.of("127.0.0.1"), 0);
        assertEquals(1, channels.size());
        assertTrue(Reach.reachable(InetAddress.getByName("127.0.0.1"), port()));
        assertFalse(Reach.reachable(ipv6, port()));
    }

    @Test
    void aFailedBindLetsGoOfTheAddressesAlreadyBound() throws Exception {
        InetAddress ipv4 = InetAddress.getByName("127.0.0.1");
        InetAddress ipv6 = InetAddress.getByName("::1");
        assumeTrue(NetworkInterface.getByInetAddress(ipv6) != null, "this machine has no IPv6 loopback");
        try (ServerSocket taken = new ServerSocket(0, 50, ipv6)) {          // something else holds [::1]:port
            int port = taken.getLocalPort();
            assertThrows(Exception.class, () -> BindAddresses.bind(server(), List.of(ipv4, ipv6), port));
            assertFalse(Reach.reachable(ipv4, port), "127.0.0.1 was let go");
        }
    }
}
