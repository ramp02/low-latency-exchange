package com.lowlatency.exchange.pipeline;

import com.lowlatency.exchange.core.MatchingEngine;

/**
 * Called on the matching thread at the edges of a batch, with the engines safe to read.
 * Used by market data to snapshot books once per batch instead of once per order (conflation).
 */
public interface BatchHook {

    /** Once, after recovery and before the pipeline starts. */
    void onStart(MatchingEngine[] engines);

    /** After the matching stage has applied the last command of a batch. */
    void onBatchEnd(MatchingEngine[] engines);

    BatchHook NONE = new BatchHook() {
        @Override
        public void onStart(MatchingEngine[] engines) {
        }

        @Override
        public void onBatchEnd(MatchingEngine[] engines) {
        }
    };
}
