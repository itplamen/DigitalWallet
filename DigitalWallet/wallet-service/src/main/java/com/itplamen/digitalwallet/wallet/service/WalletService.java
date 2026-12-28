package com.itplamen.digitalwallet.wallet.service;

import com.itplamen.digitalwallet.platform.currency.CurrencyCodes;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.wallet.entity.Reservation;
import com.itplamen.digitalwallet.wallet.entity.ReservationStatus;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.AccountsValidatedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletDomainEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.event.WalletMovementEvents;
import com.itplamen.digitalwallet.wallet.event.WalletRejectionReason;
import com.itplamen.digitalwallet.wallet.event.WalletTransferOutcomeEvent;
import com.itplamen.digitalwallet.wallet.repository.ReservationRepository;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class WalletService {

    private static final String ACCOUNTS_VALIDATED_CONSUMER = "wallet-accounts-validated";

    private final WalletRepository walletRepository;
    private final WalletEventStore walletEventStore;
    private final InboxMessageProcessor inboxMessageProcessor;
    private final ReservationRepository reservationRepository;
    private final WalletOutboxService walletOutboxService;

    public Mono<Void> processAccountsValidated(UUID eventId, AccountsValidatedEvent payload) {
        return Mono.defer(() -> {
            validate(payload);
            return inboxMessageProcessor.process(eventId, ACCOUNTS_VALIDATED_CONSUMER, () ->
                    reservationRepository.findByPaymentId(payload.id())
                            .hasElement()
                            .flatMap(alreadyProcessed -> alreadyProcessed
                                    ? Mono.empty()
                                    : settleTransfer(payload)));
        });
    }

    private Mono<Void> settleTransfer(AccountsValidatedEvent payload) {
        if (payload.sourceAccountId().equals(payload.targetAccountId())) {
            return recordNotSettled(payload.id(), WalletRejectionReason.SOURCE_AND_TARGET_ACCOUNTS_MUST_DIFFER);
        }

        String currency = CurrencyCodes.normalize(payload.currency());
        return walletRepository.findByTransferAccounts(payload.sourceAccountId(), payload.targetAccountId())
                .collectList()
                .flatMap(wallets -> {
                    Map<UUID, List<Wallet>> walletsByAccount = wallets.stream().collect(Collectors.groupingBy(Wallet::getAccountId));

                    Wallet sourceWallet = findWallet(walletsByAccount, payload.sourceAccountId(), currency);
                    if (sourceWallet == null) {
                        return recordNotSettled(payload.id(), sourceWalletRejection(walletsByAccount, payload.sourceAccountId()));
                    }

                    Wallet targetWallet = findWallet(walletsByAccount, payload.targetAccountId(), currency);
                    if (targetWallet == null) {
                        return recordNotSettled(payload.id(), targetWalletRejection(walletsByAccount, payload.targetAccountId()));
                    }

                    return postTransfer(payload, sourceWallet, targetWallet);
                });
    }

    private Wallet findWallet(Map<UUID, List<Wallet>> walletsByAccount, UUID accountId, String currency) {
        return walletsByAccount.getOrDefault(accountId, List.of()).stream()
                .filter(wallet -> currency.equals(wallet.getCurrency()))
                .findFirst()
                .orElse(null);
    }

    private WalletRejectionReason sourceWalletRejection(Map<UUID, List<Wallet>> walletsByAccount, UUID accountId) {
        return walletsByAccount.containsKey(accountId)
                ? WalletRejectionReason.SOURCE_WALLET_CURRENCY_MISMATCH
                : WalletRejectionReason.SOURCE_WALLET_NOT_FOUND;
    }

    private WalletRejectionReason targetWalletRejection(Map<UUID, List<Wallet>> walletsByAccount, UUID accountId) {
        return walletsByAccount.containsKey(accountId)
                ? WalletRejectionReason.TARGET_WALLET_CURRENCY_MISMATCH
                : WalletRejectionReason.TARGET_WALLET_NOT_FOUND;
    }

    private Mono<Reservation> createReservation(UUID walletId, AccountsValidatedEvent payload) {
        Instant now = Instant.now();
        Reservation reservation = Reservation.builder()
                .id(UUID.randomUUID())
                .walletId(walletId)
                .paymentId(payload.id())
                .amount(payload.amount())
                .status(ReservationStatus.ACTIVE)
                .createdAt(now)
                .build();
        return reservationRepository.insertActive(reservation.getId(), walletId, payload.id(), payload.amount(), now)
                .thenReturn(reservation);
    }

    private Mono<Void> postTransfer(
            AccountsValidatedEvent payload,
            Wallet sourceWallet,
            Wallet targetWallet) {
        if (sourceWallet.getBalance().compareTo(payload.amount()) < 0) {
            return recordNotSettled(payload.id(), WalletRejectionReason.INSUFFICIENT_FUNDS);
        }

        Instant now = Instant.now();
        String currency = CurrencyCodes.normalize(payload.currency());
        return walletEventStore.apply(
                        sourceWallet,
                        WalletEventType.WALLET_DEBITED,
                        new WalletDomainEvent(
                                payload.id(),
                                sourceWallet.getId(),
                                sourceWallet.getAccountId(),
                                targetWallet.getAccountId(),
                                payload.amount(),
                                currency),
                        payload.amount().negate(),
                        now)
                .then(createReservation(sourceWallet.getId(), payload))
                .flatMap(reservation -> walletEventStore.apply(
                                targetWallet,
                                WalletEventType.WALLET_CREDITED,
                                new WalletDomainEvent(
                                        payload.id(),
                                        targetWallet.getId(),
                                        targetWallet.getAccountId(),
                                        sourceWallet.getAccountId(),
                                        payload.amount(),
                                        currency),
                                payload.amount(),
                                now)
                        .then(completeReservation(reservation, ReservationStatus.CAPTURED)))
                .then(saveBalanceEvent(payload, sourceWallet, targetWallet, WalletEventType.WALLET_DEBITED, payload.amount().negate(), now))
                .then(saveBalanceEvent(payload, targetWallet, sourceWallet, WalletEventType.WALLET_CREDITED, payload.amount(), now))
                .then(recordResult(payload.id(), "COMPLETED", null, WalletEventType.WALLET_TRANSFER_SETTLED));
    }

    private Mono<Void> recordNotSettled(UUID transferId, WalletRejectionReason reason) {
        log.warn("Transfer {} failed in wallet settlement: {}", transferId, reason);
        return recordResult(transferId, "NOT_SETTLED", reason.name(), WalletEventType.WALLET_TRANSFER_NOT_SETTLED);
    }

    private Mono<Void> completeReservation(Reservation reservation, ReservationStatus status) {
        return reservationRepository.complete(reservation.getPaymentId(), status, Instant.now())
                .flatMap(updatedRows -> updatedRows == 1
                        ? Mono.empty()
                        : Mono.error(new IllegalStateException(
                                "Reservation was not active for payment " + reservation.getPaymentId())));
    }

    private Mono<Void> recordResult(UUID transferId, String status, String reason, WalletEventType eventType) {
        Instant now = Instant.now();
        return walletOutboxService.save(transferId, eventType, new WalletTransferOutcomeEvent(transferId, status, reason), now);
    }

    private Mono<Void> saveBalanceEvent(
            AccountsValidatedEvent payload,
            Wallet wallet,
            Wallet counterpartyWallet,
            WalletEventType eventType,
            BigDecimal balanceDelta,
            Instant createdAt) {
        return walletOutboxService.save(payload.id(), eventType,
                WalletMovementEvents.transfer(
                        payload.id(), wallet, counterpartyWallet.getAccountId(), payload.amount(), balanceDelta, createdAt),
                createdAt);
    }

    private void validate(AccountsValidatedEvent payload) {
        if (payload == null
                || payload.id() == null
                || payload.sourceAccountId() == null
                || payload.targetAccountId() == null
                || payload.amount() == null
                || payload.amount().signum() <= 0
                || !CurrencyCodes.isValid(payload.currency())) {
            throw new IllegalArgumentException("Transfer event has invalid wallet settlement fields");
        }

        BigDecimal normalizedAmount = payload.amount().stripTrailingZeros();
        if (normalizedAmount.scale() > 8 || normalizedAmount.precision() - normalizedAmount.scale() > 11) {
            throw new IllegalArgumentException("Transfer amount exceeds the supported precision");
        }
    }
}
