package com.lowlatency.exchange.ledger;

import com.lowlatency.exchange.gateway.OrderIds;
import com.lowlatency.exchange.marketdata.ApiRoute;
import com.lowlatency.exchange.marketdata.ApiRoute.Response;
import com.lowlatency.exchange.marketdata.MarketDataServer;

import java.util.List;
import java.util.Map;

/**
 * Ledger endpoints on the web server.
 * <pre>
 *  GET  /api/leaderboard?limit=20            P&amp;L ranking, marked to the last trade price
 *  GET  /api/trades?client=7&amp;limit=50        a client's fills, newest first
 *  GET  /api/ledger/symbols                  trades, volume, VWAP and range per symbol
 *  POST /api/participants?id=7&amp;name=MM-1     display name for the leaderboard
 * </pre>
 */
public final class LedgerApi {
    static final int MAX_NAME_LENGTH = 32;

    private LedgerApi() {
    }

    public static void register(MarketDataServer server, LedgerQueries queries) {
        server.route("/api/leaderboard", get((path, params) ->
                Response.ok(queries.leaderboardJson(intParam(params, "limit", 20, 1, 500)))));
        server.route("/api/ledger/symbols", get((path, params) -> Response.ok(queries.symbolSummaryJson())));
        server.route("/api/trades", get((path, params) -> {
            Long client = longParam(params, "client");
            if (client == null || !OrderIds.validClientId(client)) {
                return Response.error(400, "client must be a valid client id");
            }
            return Response.ok(queries.clientTradesJson(client, intParam(params, "limit", 50, 1, 1000)));
        }));
        server.route("/api/participants", (method, path, params) -> {
            if (!method.equals("POST")) {
                return Response.error(405, "use POST");
            }
            Long id = longParam(params, "id");
            String name = ApiRoute.param(params, "name");
            if (id == null || !OrderIds.validClientId(id)) {
                return Response.error(400, "id must be a valid client id");
            }
            if (name == null || name.isBlank() || name.length() > MAX_NAME_LENGTH || !printable(name)) {
                return Response.error(400, "name must be 1 to " + MAX_NAME_LENGTH + " printable characters");
            }
            queries.setParticipantName(id, name.strip());
            return Response.ok("{\"id\":" + id + "}");
        });
    }

    @FunctionalInterface
    private interface GetHandler {
        Response handle(String path, Map<String, List<String>> params) throws Exception;
    }

    private static ApiRoute get(GetHandler handler) {
        return (method, path, params) -> method.equals("GET")
                ? handler.handle(path, params)
                : Response.error(405, "use GET");
    }

    private static boolean printable(String text) {
        return text.chars().allMatch(c -> c >= 0x20 && c != 0x7f);
    }

    private static Long longParam(Map<String, List<String>> params, String name) {
        String value = ApiRoute.param(params, name);
        if (value == null) {
            return null;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static int intParam(Map<String, List<String>> params, String name, int fallback, int min, int max) {
        Long value = longParam(params, name);
        return value == null ? fallback : (int) Math.max(min, Math.min(max, value));
    }
}
