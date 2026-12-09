package com.stedi.humanbalance.sink;

/** Unchecked wrapper for the checked exceptions Spark throws when a streaming query cannot start. */
public final class StreamStartException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public StreamStartException(String message, Throwable cause) {
        super(message, cause);
    }
}
