package com.itplamen.digitalwallet.transfer.mapper;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.event.TransferEventType;
import org.mapstruct.InjectionStrategy;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

import java.time.Instant;

@Mapper(
        componentModel = "spring",
        injectionStrategy = InjectionStrategy.CONSTRUCTOR,
        uses = JsonPayloadConverter.class,
        imports = {Instant.class, TransferEventType.class})
public interface TransferOutboxMapper {

    @Mapping(target = "id", ignore = true)
    @Mapping(target = "aggregateType", constant = "Transfer")
    @Mapping(target = "aggregateId", source = "transfer.id")
    @Mapping(target = "eventType", expression = "java(TransferEventType.TRANSFER_REQUESTED.getEventType())")
    @Mapping(target = "payload", source = "transfer", qualifiedByName = "toJson")
    @Mapping(target = "headers", ignore = true)
    @Mapping(target = "publishedAt", ignore = true)
    @Mapping(target = "createdAt", expression = "java(Instant.now())")
    OutboxMessage toTransferRequestedMessage(Transfer transfer);
}
