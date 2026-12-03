package com.lowlatency.exchange.marketdata;

import java.util.List;
import java.util.Map;

/** An extra JSON endpoint served by {@link MarketDataServer}, for example the ledger's leaderboard. */
@FunctionalInterface
public interface ApiRoute {

    /**
     * @param method HTTP method, upper case
     * @param path   request path without the query string
     * @param params decoded query string parameters
     */
    Response handle(String method, String path, Map<String, List<String>> params) throws Exception;

    record Response(int status, String json) {
        public static Response ok(String json) {
            return new Response(200, json);
        }

        public static Response error(int status, String message) {
            return new Response(status, "{\"error\":" + com.lowlatency.exchange.util.Json.quote(message) + "}");
        }
    }

    /** The first value of a parameter, or null. */
    static String param(Map<String, List<String>> params, String name) {
        List<String> values = params.get(name);
        return values == null || values.isEmpty() ? null : values.get(0);
    }
}
