package com.itplamen.digitalwallet.paymentservice.service;

import com.itplamen.digitalwallet.paymentservice.event.PaymentAccountRejectedEvent;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.UUID;

@Service
@RequiredArgsConstructor
public class PaymentAccountRejectedConsumerService {

    private static final String CONSUMER = "payment-account-rejected";

    private final InboxMessageProcessor inboxMessageProcessor;
    private final PendingPaymentFailureService pendingPaymentFailureService;

    public Mono<Void> handle(UUID eventId, PaymentAccountRejectedEvent event) {
        return inboxMessageProcessor.process(eventId, CONSUMER,
                () -> pendingPaymentFailureService.fail(event.paymentId(), event.reason()));
    }
}
