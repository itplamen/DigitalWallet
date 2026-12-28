package com.itplamen.digitalwallet.transfer.mapper;

import com.itplamen.digitalwallet.contracts.transfer.TransferRequestedEvent;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import org.mapstruct.InjectionStrategy;
import org.mapstruct.Mapper;

@Mapper(componentModel = "spring", injectionStrategy = InjectionStrategy.CONSTRUCTOR)
public interface TransferEventMapper {

    TransferRequestedEvent toTransferRequestedEvent(Transfer transfer);
}
