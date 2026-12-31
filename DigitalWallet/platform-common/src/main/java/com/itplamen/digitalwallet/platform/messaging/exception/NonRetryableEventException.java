package com.itplamen.digitalwallet.platform.messaging.exception;

public class NonRetryableEventException extends RuntimeException {

    public NonRetryableEventException(String message) {
        super(message);
    }
}
