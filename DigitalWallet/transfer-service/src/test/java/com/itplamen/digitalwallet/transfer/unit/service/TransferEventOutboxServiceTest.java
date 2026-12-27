package com.itplamen.digitalwallet.transfer.unit.service;

import com.itplamen.digitalwallet.transfer.service.TransferEventOutboxService;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.mapper.JsonPayloadConverter;
import com.itplamen.digitalwallet.transfer.mapper.TransferOutboxMapperImpl;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferEventOutboxServiceTest {

    private final ObjectMapper objectMapper = JsonMapper.builder().build();

    @Mock
    private OutboxMessageRepository outboxMessageRepository;

    private TransferEventOutboxService transferEventOutboxService;

    @BeforeEach
    void setUp() {
        transferEventOutboxService = new TransferEventOutboxService(
                objectMapper,
                outboxMessageRepository,
                new TransferOutboxMapperImpl(new JsonPayloadConverter(objectMapper)));
    }

    @Test
    void saveInitiatedStoresTransferRequestedEventForTheTransfer() {
        Transfer transfer = Transfer.builder()
                .id(UUID.randomUUID())
                .sourceAccountId(UUID.randomUUID())
                .targetAccountId(UUID.randomUUID())
                .amount(new BigDecimal("12.5"))
                .currency("EUR")
                .status(TransferStatus.PENDING)
                .createdAt(Instant.now())
                .build();
        when(outboxMessageRepository.save(any(OutboxMessage.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        StepVerifier.create(transferEventOutboxService.saveInitiated(transfer)).verifyComplete();

        ArgumentCaptor<OutboxMessage> captor = ArgumentCaptor.forClass(OutboxMessage.class);
        verify(outboxMessageRepository).save(captor.capture());
        OutboxMessage message = captor.getValue();
        assertThat(message.getAggregateType()).isEqualTo("Transfer");
        assertThat(message.getAggregateId()).isEqualTo(transfer.getId().toString());
        assertThat(message.getEventType()).isEqualTo("TransferRequested");
        assertThat(message.getPublishedAt()).isNull();
        assertThat(message.getCreatedAt()).isNotNull();

        JsonNode payload = objectMapper.readTree(message.getPayload().asString());
        assertThat(payload.get("id").asString()).isEqualTo(transfer.getId().toString());
        assertThat(payload.get("sourceAccountId").asString()).isEqualTo(transfer.getSourceAccountId().toString());
        assertThat(payload.get("targetAccountId").asString()).isEqualTo(transfer.getTargetAccountId().toString());
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("12.5");
        assertThat(payload.get("currency").asString()).isEqualTo("EUR");
        assertThat(payload.get("status").asString()).isEqualTo("PENDING");
    }
}
