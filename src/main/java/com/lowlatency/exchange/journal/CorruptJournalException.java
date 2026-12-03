package com.lowlatency.exchange.journal;

/** The journal is damaged somewhere other than a torn final record, so it cannot be trusted. */
public final class CorruptJournalException extends RuntimeException {
    public CorruptJournalException(String message) {
        super(message);
    }
}
