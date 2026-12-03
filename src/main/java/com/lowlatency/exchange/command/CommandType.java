package com.lowlatency.exchange.command;

/** The kinds of request the exchange accepts. The code is what gets written to the journal. */
public enum CommandType {
    NEW_ORDER((byte) 1),
    CANCEL((byte) 2),
    MODIFY((byte) 3),
    /** Cancel every order a client has, on every symbol (used for cancel-on-disconnect). */
    CANCEL_ALL((byte) 4);

    private static final CommandType[] BY_CODE = new CommandType[5];

    static {
        for (CommandType type : values()) {
            BY_CODE[type.code] = type;
        }
    }

    public final byte code;

    CommandType(byte code) {
        this.code = code;
    }

    /** Returns the type for a journal code, or null if the code is not valid. */
    public static CommandType fromCode(byte code) {
        return code > 0 && code < BY_CODE.length ? BY_CODE[code] : null;
    }
}
