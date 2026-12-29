package com.itplamen.digitalwallet.account.unit.service;

import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.entity.AccountStatus;
import com.itplamen.digitalwallet.account.repository.AccountRepository;
import com.itplamen.digitalwallet.account.service.AccountEligibilityValidator;
import com.itplamen.digitalwallet.account.service.AccountEligibilityValidator.ValidationResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.UUID;

import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AccountEligibilityValidatorPaymentTest {

    private static final UUID ACCOUNT_ID = UUID.randomUUID();

    @Mock
    private AccountRepository accountRepository;

    @InjectMocks
    private AccountEligibilityValidator validator;

    @ParameterizedTest(name = "amount {0} with limit 1000")
    @ValueSource(strings = {"0.00000001", "999.99", "1000", "1000.00"})
    void acceptsActiveKycCheckedAccountWithinItsLimit(String amount) {
        givenAccount(AccountStatus.ACTIVE, true, "1000");

        verifyValidation(amount, new ValidationResult(true, null));
    }

    @ParameterizedTest(name = "{0}, KYC {1}, limit {2}, amount {3} -> {4}")
    @CsvSource(nullValues = "none", value = {
            "ACTIVE,    false, 1000, 10,      ACCOUNT_KYC_NOT_CHECKED",
            "ACTIVE,    true,  1000, 1000.01, PAYMENT_LIMIT_EXCEEDED",
            "ACTIVE,    true,  none, 10,      PAYMENT_LIMIT_EXCEEDED",
            "SUSPENDED, true,  1000, 10,      ACCOUNT_ACCOUNT_SUSPENDED",
            "CLOSED,    true,  1000, 10,      ACCOUNT_ACCOUNT_CLOSED"})
    void rejectsIneligiblePayment(AccountStatus status, boolean kycChecked, String limit, String amount, String reason) {
        givenAccount(status, kycChecked, limit);

        verifyValidation(amount, new ValidationResult(false, reason));
    }

    @Test
    void rejectsUnknownAccount() {
        when(accountRepository.findById(ACCOUNT_ID)).thenReturn(Mono.empty());

        verifyValidation("10", new ValidationResult(false, "ACCOUNT_NOT_FOUND"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1"})
    void rejectsNonPositiveAmountWithoutLoadingTheAccount(String amount) {
        verifyValidation(amount, new ValidationResult(false, "PAYMENT_AMOUNT_INVALID"));

        verifyNoInteractions(accountRepository);
    }

    private void givenAccount(AccountStatus status, boolean kycChecked, String limit) {
        Account account = Account.builder()
                .id(ACCOUNT_ID)
                .status(status)
                .kycChecked(kycChecked)
                .transferLimit(limit == null ? null : new BigDecimal(limit))
                .build();
        when(accountRepository.findById(ACCOUNT_ID)).thenReturn(Mono.just(account));
    }

    private void verifyValidation(String amount, ValidationResult expected) {
        StepVerifier.create(validator.validatePaymentAccount(ACCOUNT_ID, new BigDecimal(amount)))
                .expectNext(expected)
                .verifyComplete();
    }
}
