package com.itplamen.digitalwallet.wallet.service;

import com.itplamen.digitalwallet.contracts.wallet.WalletMovementEvent;
import com.itplamen.digitalwallet.platform.currency.CurrencyCodes;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import com.itplamen.digitalwallet.wallet.entity.Wallet;
import com.itplamen.digitalwallet.wallet.event.DepositConfirmedEvent;
import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import com.itplamen.digitalwallet.wallet.event.WalletMovementEvents;
import com.itplamen.digitalwallet.wallet.repository.WalletRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class DepositCreditService {

    private static final String CONSUMER = "wallet-deposit-confirmed";

    private final WalletRepository walletRepository;
    private final WalletEventStore walletEventStore;
    private final WalletOutboxService walletOutboxService;
    private final InboxMessageProcessor inboxMessageProcessor;

    public Mono<Void> creditWallet(UUID eventId, DepositConfirmedEvent payload) {
        return Mono.defer(() -> {
            validate(payload);
            return inboxMessageProcessor.process(eventId, CONSUMER, () ->
                    findWallet(payload).flatMap(wallet -> credit(payload, wallet)));
        });
    }

    private Mono<Wallet> findWallet(DepositConfirmedEvent payload) {
        String currency = CurrencyCodes.normalize(payload.currency());
        return walletRepository.findByAccountId(payload.accountId())
                .filter(wallet -> currency.equals(wallet.getCurrency()))
                .next()
                .switchIfEmpty(Mono.error(new IllegalStateException(
                        "No " + currency + " wallet to credit for payment " + payload.paymentId())));
    }

    private Mono<Void> credit(DepositConfirmedEvent payload, Wallet wallet) {
        Instant now = Instant.now();
        WalletMovementEvent event = WalletMovementEvents.deposit(payload.paymentId(), wallet, payload.amount(), now);

        return walletEventStore.apply(wallet, WalletEventType.WALLET_CREDITED, event, payload.amount(), now)
                .then(walletOutboxService.save(payload.paymentId(), WalletEventType.WALLET_CREDITED, event, now));
    }

    private void validate(DepositConfirmedEvent payload) {
        if (payload == null
                || payload.paymentId() == null
                || payload.accountId() == null
                || payload.amount() == null
                || payload.amount().signum() <= 0
                || !CurrencyCodes.isValid(payload.currency())) {
            throw new IllegalArgumentException("DepositConfirmed event has invalid credit fields");
        }
    }
}
