package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.wallet.TestcontainersConfiguration;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.entity.Reservation;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.entity.WalletEvent;
import com.itplamen.digitalwallet.wallet.event.AccountsValidatedEvent;
import com.itplamen.digitalwallet.wallet.repository.ReservationRepository;
import com.itplamen.digitalwallet.wallet.repository.WalletEventRepository;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import com.itplamen.digitalwallet.wallet.service.WalletService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
abstract class AbstractWalletIntegrationTest {

    protected static final String ACCOUNTS_VALIDATED_CONSUMER = "wallet-accounts-validated";

    @Autowired
    protected WalletService walletService;
    @Autowired
    protected WalletRepository walletRepository;
    @Autowired
    protected WalletEventRepository walletEventRepository;
    @Autowired
    protected ReservationRepository reservationRepository;
    @Autowired
    protected OutboxMessageRepository outboxMessageRepository;
    @Autowired
    protected InboxMessageRepository inboxMessageRepository;
    @Autowired
    protected ObjectMapper objectMapper;

    protected Wallet createWallet(UUID accountId, String currency, String balance) {
        return walletRepository.save(Wallet.builder()
                        .id(UUID.randomUUID())
                        .accountId(accountId)
                        .balance(new BigDecimal(balance))
                        .currency(currency)
                        .createdAt(Instant.now())
                        .build())
                .block();
    }

    protected Wallet reload(Wallet wallet) {
        return walletRepository.findById(wallet.getId()).block();
    }

    protected List<WalletEvent> walletEvents(Wallet wallet) {
        return walletEventRepository.findAll()
                .filter(event -> event.getWalletId().equals(wallet.getId()))
                .collectSortedList(Comparator.comparing(WalletEvent::getVersion))
                .block();
    }

    protected Reservation reservationFor(UUID transferId) {
        return reservationRepository.findByPaymentId(transferId).block();
    }

    protected List<OutboxMessage> outboxMessagesFor(UUID transferId) {
        return outboxMessageRepository.findAll()
                .filter(message -> message.getAggregateId().equals(transferId.toString()))
                .collectList()
                .block();
    }

    protected List<OutboxMessage> outboxMessagesFor(UUID transferId, WalletEventType eventType) {
        return outboxMessagesFor(transferId).stream()
                .filter(message -> message.getEventType().equals(eventType.getEventType()))
                .toList();
    }

    protected List<InboxMessage> inboxMessagesFor(UUID eventId) {
        return inboxMessagesFor(eventId, ACCOUNTS_VALIDATED_CONSUMER);
    }

    protected List<InboxMessage> inboxMessagesFor(UUID eventId, String consumer) {
        return inboxMessageRepository.findAll()
                .filter(message -> message.getId().equals(eventId) && consumer.equals(message.getConsumer()))
                .collectList()
                .block();
    }

    protected AccountsValidatedEvent payload(UUID transferId, UUID sourceAccountId, UUID targetAccountId, String amount, String currency) {
        return new AccountsValidatedEvent(transferId, sourceAccountId, targetAccountId, new BigDecimal(amount), currency);
    }

    protected JsonNode json(String payload) {
        return objectMapper.readTree(payload);
    }
}
