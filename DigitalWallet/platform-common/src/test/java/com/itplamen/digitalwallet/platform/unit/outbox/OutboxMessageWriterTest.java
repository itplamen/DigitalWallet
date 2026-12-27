package com.itplamen.digitalwallet.platform.unit.outbox;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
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

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxMessageWriterTest {

    private final ObjectMapper objectMapper = JsonMapper.builder().build();

    @Mock
    private OutboxMessageRepository outboxMessageRepository;

    private OutboxMessageWriter outboxMessageWriter;

    @BeforeEach
    void setUp() {
        outboxMessageWriter = new OutboxMessageWriter(objectMapper, outboxMessageRepository);
    }

    @Test
    void savesUnpublishedMessageWithSerializedPayload() {
        UUID aggregateId = UUID.randomUUID();
        when(outboxMessageRepository.save(any(OutboxMessage.class))).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        Instant before = Instant.now();

        StepVerifier.create(outboxMessageWriter.save("Payment", aggregateId, "DepositRequested", new Sample("abc", 5)))
                .verifyComplete();

        OutboxMessage message = savedMessage();
        assertThat(message.getAggregateType()).isEqualTo("Payment");
        assertThat(message.getAggregateId()).isEqualTo(aggregateId.toString());
        assertThat(message.getEventType()).isEqualTo("DepositRequested");
        assertThat(message.getPublishedAt()).isNull();
        assertThat(message.getCreatedAt()).isBetween(before, Instant.now());
        JsonNode payload = objectMapper.readTree(message.getPayload().asString());
        assertThat(payload.get("name").asString()).isEqualTo("abc");
        assertThat(payload.get("count").asInt()).isEqualTo(5);
    }

    @Test
    void usesGivenCreatedAt() {
        Instant createdAt = Instant.parse("2026-01-02T03:04:05Z");
        when(outboxMessageRepository.save(any(OutboxMessage.class))).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        StepVerifier.create(outboxMessageWriter.save("Wallet", UUID.randomUUID(), "FundsReserved", new Sample("abc", 1), createdAt))
                .verifyComplete();

        assertThat(savedMessage().getCreatedAt()).isEqualTo(createdAt);
    }

    @Test
    void failsWithoutSavingWhenPayloadCannotBeSerialized() {
        UUID aggregateId = UUID.randomUUID();

        StepVerifier.create(outboxMessageWriter.save("Payment", aggregateId, "DepositRequested", new Unserializable()))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(IllegalStateException.class);
                    assertThat(error).hasMessage("Failed to serialize DepositRequested event for aggregate " + aggregateId);
                })
                .verify();

        verify(outboxMessageRepository, never()).save(any(OutboxMessage.class));
    }

    @Test
    void propagatesRepositoryFailure() {
        when(outboxMessageRepository.save(any(OutboxMessage.class))).thenReturn(Mono.error(new IllegalStateException("db down")));

        StepVerifier.create(outboxMessageWriter.save("Payment", UUID.randomUUID(), "DepositRequested", new Sample("abc", 1)))
                .expectErrorMessage("db down")
                .verify();
    }

    private OutboxMessage savedMessage() {
        ArgumentCaptor<OutboxMessage> captor = ArgumentCaptor.forClass(OutboxMessage.class);
        verify(outboxMessageRepository).save(captor.capture());
        return captor.getValue();
    }

    record Sample(String name, int count) { }

    static class Unserializable {

        public String getValue() {
            throw new IllegalStateException("cannot be serialized");
        }
    }
}
