package com.itplamen.digitalwallet.transfer.unit.mapper;

import com.itplamen.digitalwallet.transfer.dto.TransferRequest;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.transfer.mapper.TransferMapper;
import org.junit.jupiter.api.Test;
import org.mapstruct.factory.Mappers;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TransferMapperTest {

    private final TransferMapper mapper = Mappers.getMapper(TransferMapper.class);

    @Test
    void mapsRequestToPendingTransfer() {
        UUID sourceAccountId = UUID.randomUUID();
        UUID targetAccountId = UUID.randomUUID();
        TransferRequest request = new TransferRequest(sourceAccountId, targetAccountId, new BigDecimal("12.50"), "EUR");
        Instant before = Instant.now();

        Transfer transfer = mapper.toEntity(request);

        assertThat(transfer.getSourceAccountId()).isEqualTo(sourceAccountId);
        assertThat(transfer.getTargetAccountId()).isEqualTo(targetAccountId);
        assertThat(transfer.getAmount()).isEqualByComparingTo("12.50");
        assertThat(transfer.getCurrency()).isEqualTo("EUR");
        assertThat(transfer.getStatus()).isEqualTo(TransferStatus.PENDING);
        assertThat(transfer.getCreatedAt()).isBetween(before, Instant.now());
    }

    @Test
    void leavesPersistenceManagedFieldsEmpty() {
        TransferRequest request = new TransferRequest(UUID.randomUUID(), UUID.randomUUID(), BigDecimal.TEN, "EUR");

        Transfer transfer = mapper.toEntity(request);

        assertThat(transfer.getId()).isNull();
        assertThat(transfer.getUpdatedAt()).isNull();
        assertThat(transfer.getVersion()).isNull();
    }
}
