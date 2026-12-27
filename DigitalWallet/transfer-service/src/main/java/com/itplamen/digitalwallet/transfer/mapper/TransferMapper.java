package com.itplamen.digitalwallet.transfer.mapper;

import com.itplamen.digitalwallet.transfer.dto.TransferRequest;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;

import java.time.Instant;

@Mapper(componentModel = "spring", imports = {Instant.class, TransferStatus.class})
public interface TransferMapper {

    @Mapping(target = "id", ignore = true)
    @Mapping(target = "status", expression = "java(TransferStatus.PENDING)")
    @Mapping(target = "createdAt", expression = "java(Instant.now())")
    @Mapping(target = "updatedAt", ignore = true)
    @Mapping(target = "version", ignore = true)
    Transfer toEntity(TransferRequest request);
}
