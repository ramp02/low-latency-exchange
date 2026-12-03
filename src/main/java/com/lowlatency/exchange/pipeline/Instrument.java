package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.core.EngineConfig;

/**
 * A tradable symbol. Symbol IDs must be 0, 1, 2, ... so engines can be found by array index.
 */
public record Instrument(int symbolId, String symbol, EngineConfig engineConfig) {
}
