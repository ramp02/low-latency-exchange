package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.core.EngineConfig;
import com.lowlatency.exchange.risk.RiskLimits;

/**
 * A tradable symbol. Symbol IDs must be 0, 1, 2, ... so engines can be found by array index.
 */
public record Instrument(int symbolId, String symbol, EngineConfig engineConfig, RiskLimits riskLimits) {

    /** An instrument with no risk limits. */
    public Instrument(int symbolId, String symbol, EngineConfig engineConfig) {
        this(symbolId, symbol, engineConfig, RiskLimits.NONE);
    }
}
