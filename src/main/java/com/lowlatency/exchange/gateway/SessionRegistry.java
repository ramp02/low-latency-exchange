package com.lowlatency.exchange.gateway;

import io.netty.channel.Channel;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Which connection each logged-on client is using. Written by network threads (logon, disconnect)
 * and read by the matching thread when it sends events, hence a concurrent map.
 */
public final class SessionRegistry {
    private final ConcurrentHashMap<Long, Channel> sessions = new ConcurrentHashMap<>();

    /** Returns false if the client already has a live session. */
    boolean register(long clientId, Channel channel) {
        return sessions.putIfAbsent(clientId, channel) == null;
    }

    void unregister(long clientId, Channel channel) {
        sessions.remove(clientId, channel);
    }

    Channel channelOf(long clientId) {
        return sessions.get(clientId);
    }

    public int size() {
        return sessions.size();
    }
}
