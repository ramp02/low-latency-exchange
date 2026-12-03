package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.core.MatchingEngine;

/**
 * Applies a command to the right engine. Live trading and journal replay both go through this one
 * method, which is what guarantees replay does exactly what live trading did.
 */
final class CommandApplier {
    private final MatchingEngine[] engines;

    CommandApplier(MatchingEngine[] engines) {
        this.engines = engines;
    }

    void apply(Command command) {
        MatchingEngine engine = engines[command.symbolId];
        switch (command.type) {
            case NEW_ORDER -> engine.submit(command.orderId, command.clientId, command.side, command.orderType,
                    command.timeInForce, command.price, command.stopPrice, command.quantity);
            case CANCEL -> engine.cancel(command.orderId);
            case MODIFY -> engine.modify(command.orderId, command.price, command.quantity);
        }
    }
}
