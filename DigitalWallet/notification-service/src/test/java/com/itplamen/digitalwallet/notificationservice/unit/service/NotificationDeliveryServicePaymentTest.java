package com.itplamen.digitalwallet.notificationservice.unit.service;

import com.itplamen.digitalwallet.notificationservice.dto.NotificationEvent;
import com.itplamen.digitalwallet.notificationservice.entity.NotificationRecord;
import com.itplamen.digitalwallet.notificationservice.entity.Recipient;
import com.itplamen.digitalwallet.notificationservice.repository.NotificationRepository;
import com.itplamen.digitalwallet.notificationservice.repository.RecipientRepository;
import com.itplamen.digitalwallet.notificationservice.service.EmailSender;
import com.itplamen.digitalwallet.notificationservice.service.NotificationDeliveryService;
import com.itplamen.digitalwallet.notificationservice.service.SseNotificationHub;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NotificationDeliveryServicePaymentTest {

    private static final String CONSUMER = "notification-payment-events";

    @Mock
    private InboxMessageProcessor inboxMessageProcessor;
    @Mock
    private NotificationRepository notificationRepository;
    @Mock
    private RecipientRepository recipientRepository;
    @Mock
    private EmailSender emailSender;
    @Mock
    private SseNotificationHub sseNotificationHub;

    @InjectMocks
    private NotificationDeliveryService service;

    private final UUID eventId = UUID.randomUUID();
    private final UUID paymentId = UUID.randomUUID();
    private final UUID accountId = UUID.randomUUID();

    @ParameterizedTest(name = "{0}")
    @CsvSource(nullValues = "none", value = {
            "COMPLETED, none,               completed, ''",
            "FAILED,    INSUFFICIENT_FUNDS, failed,    '\nReason: INSUFFICIENT_FUNDS'"})
    void emailsAndPushesTheWithdrawalOutcome(String status, String reason, String word, String reasonLine) {
        givenARecipient("user@example.com");
        String subject = "Digital Wallet withdrawal " + word;
        String body = "Hello User,\n\nWithdrawal " + paymentId + " is " + word + ".\nAmount: 25.50 EUR" + reasonLine;
        when(emailSender.send("user@example.com", subject, body)).thenReturn(Mono.empty());
        NotificationEvent event = new NotificationEvent(
                eventId, null, paymentId, status, reason, new BigDecimal("25.50"), "EUR");
        when(sseNotificationHub.emit(accountId, event)).thenReturn(true);

        StepVerifier.create(process(status, reason)).verifyComplete();

        verify(emailSender).send("user@example.com", subject, body);
        verify(sseNotificationHub).emit(accountId, event);
        assertThat(savedNotifications(2))
                .extracting(NotificationRecord::getChannel, NotificationRecord::getTemplate, NotificationRecord::getStatus)
                .containsExactlyInAnyOrder(
                        tuple("EMAIL", "WITHDRAWAL_" + status, "SENT"),
                        tuple("SSE", "WITHDRAWAL_" + status, "SENT"));
    }

    @Test
    void recordsFailedDeliveriesWhenThereIsNoEmailAndNoOpenStream() {
        givenARecipient(null);

        StepVerifier.create(process("COMPLETED", null)).verifyComplete();

        verifyNoInteractions(emailSender);
        assertThat(savedNotifications(2))
                .extracting(NotificationRecord::getChannel, NotificationRecord::getStatus)
                .containsExactlyInAnyOrder(tuple("EMAIL", "FAILED"), tuple("SSE", "FAILED"));
    }

    @Test
    void doesNothingWhenTheEventWasAlreadyProcessed() {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any())).thenReturn(Mono.empty());

        StepVerifier.create(process("COMPLETED", null)).verifyComplete();

        verifyNoInteractions(recipientRepository, emailSender, sseNotificationHub, notificationRepository);
    }

    @ParameterizedTest(name = "missing payment ID: {0}")
    @CsvSource({"true", "false"})
    void rejectsAPayloadWithoutItsIds(boolean missingPaymentId) {
        StepVerifier.create(service.processPayment(
                        eventId, "WITHDRAWAL",
                        missingPaymentId ? null : paymentId,
                        missingPaymentId ? accountId : null,
                        "COMPLETED", null, BigDecimal.ONE, "EUR"))
                .expectError(IllegalArgumentException.class)
                .verify();

        verifyNoInteractions(inboxMessageProcessor);
    }

    private Mono<Void> process(String status, String reason) {
        return service.processPayment(
                eventId, "WITHDRAWAL", paymentId, accountId, status, reason, new BigDecimal("25.50"), "EUR");
    }

    private void givenARecipient(String email) {
        when(inboxMessageProcessor.process(eq(eventId), eq(CONSUMER), any()))
                .thenAnswer(invocation -> invocation.<Supplier<Mono<?>>>getArgument(2).get());
        when(recipientRepository.findById(accountId))
                .thenReturn(Mono.just(Recipient.builder().accountId(accountId).email(email).name("User").build()));
        when(recipientRepository.upsert(eq(accountId), eq(email), eq("User"), any())).thenReturn(Mono.just(1));
        when(notificationRepository.save(any(NotificationRecord.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
    }

    private List<NotificationRecord> savedNotifications(int count) {
        ArgumentCaptor<NotificationRecord> captor = ArgumentCaptor.forClass(NotificationRecord.class);
        verify(notificationRepository, times(count)).save(captor.capture());
        return captor.getAllValues();
    }
}
