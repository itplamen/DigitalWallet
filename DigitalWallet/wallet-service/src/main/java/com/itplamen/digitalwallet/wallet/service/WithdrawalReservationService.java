package com.itplamen.digitalwallet.wallet.service;

import com.itplamen.digitalwallet.platform.currency.CurrencyCodes;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.FundsReservationFailedEvent;
import com.itplamen.digitalwallet.wallet.event.FundsReservedEvent;
import com.itplamen.digitalwallet.wallet.event.PaymentAccountValidatedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.event.WalletMovementEvents;
import com.itplamen.digitalwallet.wallet.repository.ReservationRepository;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class WithdrawalReservationService {

    private static final String CONSUMER = "wallet-withdrawal-account-validated";

    private final WalletRepository walletRepository;
    private final WalletEventStore walletEventStore;
    private final WalletOutboxService walletOutboxService;
    private final InboxMessageProcessor inboxMessageProcessor;
    private final ReservationRepository reservationRepository;

    public Mono<Void> reserveFunds(UUID eventId, PaymentAccountValidatedEvent payload) {
        return Mono.defer(() -> {
            validate(payload);
            return inboxMessageProcessor.process(eventId, CONSUMER, () ->
                    reservationRepository.findByPaymentId(payload.paymentId())
                            .hasElement()
                            .flatMap(alreadyReserved -> alreadyReserved
                                    ? Mono.empty()
                                    : reserve(payload)));
        });
    }

    private Mono<Void> reserve(PaymentAccountValidatedEvent payload) {
        if (!CurrencyCodes.isValid(payload.currency())) {
            return rejectReservation(payload, "INVALID_CURRENCY");
        }

        String currency = CurrencyCodes.normalize(payload.currency());
        return walletRepository.findByAccountId(payload.accountId())
                .collectList()
                .flatMap(wallets -> {
                    if (wallets.isEmpty()) {
                        return rejectReservation(payload, "WALLET_NOT_FOUND");
                    }

                    return wallets.stream()
                            .filter(wallet -> currency.equals(wallet.getCurrency()))
                            .findFirst()
                            .map(wallet -> holdOrReject(payload, wallet, currency))
                            .orElseGet(() -> rejectReservation(payload, "CURRENCY_MISMATCH"));
                });
    }

    private Mono<Void> holdOrReject(PaymentAccountValidatedEvent payload, Wallet wallet, String currency) {
        return wallet.getBalance().compareTo(payload.amount()) >= 0
                ? holdFunds(payload, wallet, currency)
                : rejectReservation(payload, "INSUFFICIENT_FUNDS");
    }

    private Mono<Void> rejectReservation(PaymentAccountValidatedEvent payload, String reason) {
        log.warn("Funds reservation for payment {} failed: {}", payload.paymentId(), reason);
        return walletOutboxService.save(
                payload.paymentId(),
                WalletEventType.FUNDS_RESERVATION_FAILED,
                new FundsReservationFailedEvent(payload.paymentId(), reason),
                Instant.now());
    }

    private Mono<Void> holdFunds(PaymentAccountValidatedEvent payload, Wallet wallet, String currency) {
        Instant now = Instant.now();
        FundsReservedEvent event = new FundsReservedEvent(
                payload.paymentId(), wallet.getId(), wallet.getAccountId(), payload.amount(), currency);

        return walletEventStore.apply(wallet, WalletEventType.FUNDS_RESERVED, event, payload.amount().negate(), now)
                .then(reservationRepository.insertActive(
                        UUID.randomUUID(), wallet.getId(), payload.paymentId(), payload.amount(), now))
                .then(walletOutboxService.save(payload.paymentId(), WalletEventType.FUNDS_RESERVED,
                        WalletMovementEvents.funds(payload.paymentId(), wallet, payload.amount(), payload.amount().negate(), now), now));
    }

    private void validate(PaymentAccountValidatedEvent payload) {
        if (payload == null
                || payload.paymentId() == null
                || payload.accountId() == null
                || payload.amount() == null
                || payload.amount().signum() <= 0) {
            throw new IllegalArgumentException("WithdrawalAccountValidated event has invalid reservation fields");
        }

        BigDecimal normalizedAmount = payload.amount().stripTrailingZeros();
        if (normalizedAmount.scale() > 8 || normalizedAmount.precision() - normalizedAmount.scale() > 11) {
            throw new IllegalArgumentException("Withdrawal amount exceeds the supported precision");
        }
    }
}
