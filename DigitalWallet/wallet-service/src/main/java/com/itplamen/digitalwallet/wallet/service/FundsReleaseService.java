package com.itplamen.digitalwallet.wallet.service;

import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.wallet.entity.Reservation;
import com.itplamen.digitalwallet.wallet.entity.ReservationStatus;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.FundsReleasedEvent;
import com.itplamen.digitalwallet.wallet.event.PayoutFailedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.event.WalletMovementEvents;
import com.itplamen.digitalwallet.wallet.repository.ReservationRepository;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class FundsReleaseService {

    private static final String CONSUMER = "wallet-payout-failed";

    private final WalletRepository walletRepository;
    private final WalletEventStore walletEventStore;
    private final WalletOutboxService walletOutboxService;
    private final InboxMessageProcessor inboxMessageProcessor;
    private final ReservationRepository reservationRepository;

    public Mono<Void> releaseFunds(UUID eventId, PayoutFailedEvent payload) {
        return Mono.defer(() -> {
            if (payload == null || payload.paymentId() == null) {
                return Mono.error(new IllegalArgumentException("PayoutFailed event has no paymentId"));
            }

            return inboxMessageProcessor.process(eventId, CONSUMER, () ->
                    reservationRepository.findByPaymentId(payload.paymentId())
                            .filter(reservation -> reservation.getStatus() == ReservationStatus.ACTIVE)
                            .flatMap(this::release));
        });
    }

    private Mono<Void> release(Reservation reservation) {
        return walletRepository.getById(reservation.getWalletId())
                .flatMap(wallet -> releaseToWallet(wallet, reservation));
    }

    private Mono<Void> releaseToWallet(Wallet wallet, Reservation reservation) {
        Instant now = Instant.now();
        FundsReleasedEvent event = new FundsReleasedEvent(
                reservation.getPaymentId(), wallet.getId(), wallet.getAccountId(), reservation.getAmount(), wallet.getCurrency());

        return walletEventStore.apply(wallet, WalletEventType.FUNDS_RELEASED, event, reservation.getAmount(), now)
                .then(reservationRepository.complete(reservation.getPaymentId(), ReservationStatus.RELEASED, now))
                .flatMap(updatedRows -> updatedRows == 1
                        ? Mono.empty()
                        : Mono.error(new IllegalStateException(
                                "Reservation was not active for payment " + reservation.getPaymentId())))
                .then(walletOutboxService.save(reservation.getPaymentId(), WalletEventType.FUNDS_RELEASED,
                        WalletMovementEvents.funds(reservation.getPaymentId(), wallet, reservation.getAmount(), reservation.getAmount(), now), now));
    }
}
