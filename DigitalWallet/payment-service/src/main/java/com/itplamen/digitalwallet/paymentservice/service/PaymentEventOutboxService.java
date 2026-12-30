package com.itplamen.digitalwallet.paymentservice.service;

import com.itplamen.digitalwallet.contracts.payment.DepositRequestedEvent;
import com.itplamen.digitalwallet.contracts.payment.PaymentEventType;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalCompletedEvent;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalFailedEvent;
import com.itplamen.digitalwallet.contracts.payment.WithdrawalRequestedEvent;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.contracts.payment.DepositCompletedEvent;
import com.itplamen.digitalwallet.paymentservice.event.DepositConfirmedEvent;
import com.itplamen.digitalwallet.contracts.payment.DepositFailedEvent;
import com.itplamen.digitalwallet.paymentservice.event.PayoutFailedEvent;
import com.itplamen.digitalwallet.paymentservice.event.PayoutSucceededEvent;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

@Service
@RequiredArgsConstructor
public class PaymentEventOutboxService {

    private final OutboxMessageWriter outboxMessageWriter;

    public Mono<Void> saveWithdrawalRequested(Payment payment) {
        return save(payment, PaymentEventType.WITHDRAWAL_REQUESTED.getEventType(), new WithdrawalRequestedEvent(
                payment.getId(), payment.getAccountId(), payment.getAmount(), payment.getCurrency()));
    }

    public Mono<Void> saveDepositRequested(Payment payment) {
        return save(payment, PaymentEventType.DEPOSIT_REQUESTED.getEventType(), new DepositRequestedEvent(
                payment.getId(), payment.getAccountId(), payment.getAmount(), payment.getCurrency()));
    }

    public Mono<Void> saveDepositConfirmed(Payment payment) {
        return save(payment, "DepositConfirmed", new DepositConfirmedEvent(
                payment.getId(), payment.getAccountId(), payment.getAmount(), payment.getCurrency()));
    }

    public Mono<Void> saveDepositCompleted(Payment payment) {
        return save(payment, PaymentEventType.DEPOSIT_COMPLETED.getEventType(), new DepositCompletedEvent(
                payment.getId(), payment.getAccountId(), payment.getAmount(), payment.getCurrency()));
    }

    public Mono<Void> saveDepositFailed(Payment payment) {
        return save(payment, PaymentEventType.DEPOSIT_FAILED.getEventType(), new DepositFailedEvent(
                payment.getId(), payment.getAccountId(), payment.getAmount(), payment.getCurrency(), payment.getReason()));
    }

    public Mono<Void> savePayoutSucceeded(Payment payment) {
        return save(payment, "PayoutSucceeded", new PayoutSucceededEvent(
                payment.getId(), payment.getAccountId(), payment.getAmount(), payment.getCurrency()));
    }

    public Mono<Void> savePayoutFailed(Payment payment, String reason) {
        return save(payment, "PayoutFailed", new PayoutFailedEvent(
                payment.getId(), payment.getAccountId(), payment.getAmount(), payment.getCurrency(), reason));
    }

    public Mono<Void> saveWithdrawalCompleted(Payment payment) {
        return save(payment, PaymentEventType.WITHDRAWAL_COMPLETED.getEventType(), new WithdrawalCompletedEvent(
                payment.getId(), payment.getAccountId(), payment.getAmount(), payment.getCurrency()));
    }

    public Mono<Void> saveWithdrawalFailed(Payment payment) {
        return save(payment, PaymentEventType.WITHDRAWAL_FAILED.getEventType(), new WithdrawalFailedEvent(
                payment.getId(), payment.getAccountId(), payment.getAmount(), payment.getCurrency(), payment.getReason()));
    }

    private Mono<Void> save(Payment payment, String eventType, Object event) {
        return outboxMessageWriter.save("Payment", payment.getId(), eventType, event);
    }
}
