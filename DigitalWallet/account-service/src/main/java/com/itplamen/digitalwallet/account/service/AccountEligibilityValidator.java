package com.itplamen.digitalwallet.account.service;

import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.entity.AccountStatus;
import com.itplamen.digitalwallet.account.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

@Component
@RequiredArgsConstructor
public class AccountEligibilityValidator {

    private final AccountRepository accountRepository;

    public Mono<ValidationResult> validateTransferAccounts(
            UUID sourceAccountId,
            UUID targetAccountId,
            BigDecimal amount) {
        if (sourceAccountId == null || targetAccountId == null) {
            return Mono.error(new IllegalArgumentException("Transfer source and target account IDs are required"));
        }
        if (amount == null || amount.signum() <= 0) {
            return Mono.error(new IllegalArgumentException("Transfer amount must be positive"));
        }

        return accountRepository.findByIds(sourceAccountId, targetAccountId)
                .collectMap(Account::getId)
                .map(accounts -> validateTransferAccounts(accounts, sourceAccountId, targetAccountId, amount));
    }

    public Mono<ValidationResult> validatePaymentAccount(UUID accountId, BigDecimal amount) {
        if (accountId == null) {
            return Mono.just(ValidationResult.rejected("ACCOUNT_ID_REQUIRED"));
        }
        if (amount == null || amount.signum() <= 0) {
            return Mono.just(ValidationResult.rejected("PAYMENT_AMOUNT_INVALID"));
        }

        return accountRepository.findById(accountId)
                .map(account -> {
                    String reason = accountEligibilityFailure(account, AccountRole.PAYER);
                    if (reason != null) {
                        return ValidationResult.rejected(reason);
                    }
                    if (exceedsTransferLimit(account, amount)) {
                        return ValidationResult.rejected("PAYMENT_LIMIT_EXCEEDED");
                    }
                    return ValidationResult.accepted();
                })
                .defaultIfEmpty(ValidationResult.rejected("ACCOUNT_NOT_FOUND"));
    }

    private ValidationResult validateTransferAccounts(
            Map<UUID, Account> accounts,
            UUID sourceAccountId,
            UUID targetAccountId,
            BigDecimal amount) {
        Account source = accounts.get(sourceAccountId);
        String sourceFailure = accountEligibilityFailure(source, AccountRole.SOURCE);
        if (sourceFailure != null) {
            return ValidationResult.rejected(sourceFailure);
        }
        if (exceedsTransferLimit(source, amount)) {
            return ValidationResult.rejected("TRANSFER_LIMIT_EXCEEDED");
        }

        String targetFailure = accountEligibilityFailure(accounts.get(targetAccountId), AccountRole.TARGET);
        return targetFailure == null
                ? ValidationResult.accepted()
                : ValidationResult.rejected(targetFailure);
    }

    private boolean exceedsTransferLimit(Account account, BigDecimal amount) {
        return account.getTransferLimit() == null || amount.compareTo(account.getTransferLimit()) > 0;
    }

    private String accountEligibilityFailure(Account account, AccountRole role) {
        if (account == null) {
            return role.accountLabel + "_NOT_FOUND";
        }

        return switch (account.getStatus()) {
            case ACTIVE -> Boolean.TRUE.equals(account.getKycChecked())
                    ? null
                    : role.kycLabel + "_KYC_NOT_CHECKED";
            case SUSPENDED -> role.accountLabel + "_SUSPENDED";
            case CLOSED -> role.accountLabel + "_CLOSED";
        };
    }

    @RequiredArgsConstructor
    private enum AccountRole {
        PAYER("ACCOUNT", "ACCOUNT"),
        SOURCE("SOURCE_ACCOUNT", "SOURCE"),
        TARGET("TARGET_ACCOUNT", "TARGET");

        private final String accountLabel;
        private final String kycLabel;
    }

    public record ValidationResult(boolean valid, String reason) {
        private static ValidationResult accepted() {
            return new ValidationResult(true, null);
        }

        private static ValidationResult rejected(String reason) {
            return new ValidationResult(false, reason);
        }
    }
}
