package com.itplamen.digitalwallet.queryservice.exception;

import java.util.UUID;

public class OperationNotFoundException extends RuntimeException {

    public OperationNotFoundException(UUID operationId) {
        super("Operation not found: " + operationId);
    }
}
