package com.itplamen.digitalwallet.transfer.integration;

import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.transfer.TestcontainersConfiguration;
import com.itplamen.digitalwallet.transfer.entity.AuditLog;
import com.itplamen.digitalwallet.transfer.entity.Transfer;
import com.itplamen.digitalwallet.transfer.entity.TransferStatus;
import com.itplamen.digitalwallet.contracts.transfer.TransferEventType;
import com.itplamen.digitalwallet.transfer.repository.AuditLogRepository;
import com.itplamen.digitalwallet.transfer.repository.TransferRepository;
import com.itplamen.digitalwallet.transfer.service.TransferService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
abstract class AbstractTransferIntegrationTest {

    protected static final String WALLET_SETTLED_CONSUMER = "transfer-wallet-settled";

    @Autowired
    protected TransferService transferService;
    @Autowired
    protected TransferRepository transferRepository;
    @Autowired
    protected AuditLogRepository auditLogRepository;
    @Autowired
    protected OutboxMessageRepository outboxMessageRepository;
    @Autowired
    protected InboxMessageRepository inboxMessageRepository;
    @Autowired
    protected ObjectMapper objectMapper;

    protected Transfer createTransfer(TransferStatus status) {
        return transferRepository.save(Transfer.builder()
                        .id(UUID.randomUUID())
                        .sourceAccountId(UUID.randomUUID())
                        .targetAccountId(UUID.randomUUID())
                        .amount(new BigDecimal("25.50"))
                        .currency("EUR")
                        .status(status)
                        .createdAt(Instant.now())
                        .build())
                .block();
    }

    protected Transfer reload(Transfer transfer) {
        return transferRepository.findById(transfer.getId()).block();
    }

    protected List<AuditLog> auditLogsFor(Transfer transfer) {
        return auditLogRepository.findByTransferId(transfer.getId()).collectList().block();
    }

    protected List<OutboxMessage> outboxMessagesFor(Transfer transfer) {
        return outboxMessageRepository.findAll()
                .filter(message -> message.getAggregateId().equals(transfer.getId().toString()))
                .collectList()
                .block();
    }

    protected List<OutboxMessage> outboxMessagesFor(Transfer transfer, TransferEventType eventType) {
        return outboxMessagesFor(transfer).stream()
                .filter(message -> message.getEventType().equals(eventType.getEventType()))
                .toList();
    }

    protected List<InboxMessage> inboxMessagesFor(UUID eventId) {
        return inboxMessagesFor(eventId, WALLET_SETTLED_CONSUMER);
    }

    protected List<InboxMessage> inboxMessagesFor(UUID eventId, String consumer) {
        return inboxMessageRepository.findAll()
                .filter(message -> message.getId().equals(eventId) && consumer.equals(message.getConsumer()))
                .collectList()
                .block();
    }

    protected JsonNode json(String payload) {
        return objectMapper.readTree(payload);
    }
}
