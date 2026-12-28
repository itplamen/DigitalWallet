package com.itplamen.digitalwallet.queryservice.mapper;

import com.itplamen.digitalwallet.queryservice.entity.OperationKind;
import com.itplamen.digitalwallet.queryservice.entity.OperationState;
import com.itplamen.digitalwallet.queryservice.entity.OperationStatus;
import com.itplamen.digitalwallet.queryservice.event.TransferCompletedEvent;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class OperationStatusMapper {

    public OperationStatus toCompletedTransfer(TransferCompletedEvent event, Instant updatedAt) {
        return OperationStatus.builder()
                .id(event.transferId())
                .kind(OperationKind.TRANSFER)
                .status(OperationState.COMPLETED)
                .amount(event.amount())
                .currency(event.currency())
                .sourceAccountId(event.sourceAccountId())
                .targetAccountId(event.targetAccountId())
                .updatedAt(updatedAt)
                .build();
    }
}
