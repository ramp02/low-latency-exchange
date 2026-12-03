package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.core.ExecutionListener;

/**
 * Creates listeners that see every event, including those replayed from the journal during recovery.
 *
 * <p>Ordinary listeners are gated during recovery because their events already went out before the
 * restart. A downstream store such as a trade ledger is different: it may have missed events (it
 * crashed too, or its file was deleted), so it sees the replay and must skip what it already has.
 * Listeners made here must therefore be idempotent.
 */
@FunctionalInterface
public interface AuditListenerFactory {

    ExecutionListener create(int symbolId, CommandContext context);

    AuditListenerFactory NONE = (symbolId, context) -> ExecutionListener.NO_OP;
}
