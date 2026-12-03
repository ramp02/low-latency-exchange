package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.command.Command;
import com.lowlatency.exchange.command.CommandType;
import com.lowlatency.exchange.core.ExecutionListener;
import com.lowlatency.exchange.core.MatchingEngine;
import com.lowlatency.exchange.core.RejectReason;
import com.lowlatency.exchange.risk.RiskTracker;

import java.util.List;
import java.util.function.IntFunction;

/**
 * The deterministic core: risk checks, then the matching engine, for every instrument.
 *
 * <p>Live trading and journal replay both go through {@link #apply(Command)}, which is what
 * guarantees replay does exactly what live trading did, including risk decisions.
 */
final class CommandApplier {
    final MatchingEngine[] engines;
    final RiskTracker[] risk;
    private final ExecutionListener[] outputs;
    private final CommandContext context;

    CommandApplier(List<Instrument> instruments, IntFunction<ExecutionListener> downstream) {
        this(instruments, downstream, new CommandContext());
    }

    /**
     * @param downstream per symbol, where events go after the risk tracker has seen them
     * @param context    updated with each command's sequence and timestamp before it is applied
     */
    CommandApplier(List<Instrument> instruments, IntFunction<ExecutionListener> downstream, CommandContext context) {
        this.context = context;
        int n = instruments.size();
        engines = new MatchingEngine[n];
        risk = new RiskTracker[n];
        outputs = new ExecutionListener[n];
        for (Instrument instrument : instruments) {
            int id = instrument.symbolId();
            risk[id] = new RiskTracker(instrument.riskLimits());
            outputs[id] = new TeeListener(risk[id], downstream.apply(id));
            engines[id] = new MatchingEngine(instrument.symbol(), instrument.engineConfig(), outputs[id]);
            risk[id].attach(engines[id]);
        }
    }

    void apply(Command command) {
        context.set(command.sequence, command.timestampMillis);
        if (command.type == CommandType.CANCEL_ALL) {
            for (MatchingEngine engine : engines) {
                engine.cancelAll(command.clientId);
            }
            return;
        }
        int symbol = command.symbolId;
        RejectReason refused = risk[symbol].check(command);
        if (refused != null) {
            outputs[symbol].onRejected(command.orderId, refused);
            return;
        }
        MatchingEngine engine = engines[symbol];
        switch (command.type) {
            case NEW_ORDER -> engine.submit(command.orderId, command.clientId, command.side, command.orderType,
                    command.timeInForce, command.price, command.stopPrice, command.quantity);
            case CANCEL -> engine.cancel(command.orderId);
            case MODIFY -> engine.modify(command.orderId, command.price, command.quantity);
            case CANCEL_ALL -> throw new IllegalStateException("handled above");
        }
    }
}
