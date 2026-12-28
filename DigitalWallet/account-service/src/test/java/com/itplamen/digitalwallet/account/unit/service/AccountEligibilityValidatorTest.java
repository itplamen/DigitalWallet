package com.itplamen.digitalwallet.account.unit.service;

import com.itplamen.digitalwallet.account.entity.Account;
import com.itplamen.digitalwallet.account.entity.AccountStatus;
import com.itplamen.digitalwallet.account.repository.AccountRepository;
import com.itplamen.digitalwallet.account.service.AccountEligibilityValidator;
import com.itplamen.digitalwallet.account.service.AccountEligibilityValidator.ValidationResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;

import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AccountEligibilityValidatorTest {

    private static final UUID SOURCE_ID = UUID.randomUUID();
    private static final UUID TARGET_ID = UUID.randomUUID();

    @Mock
    private AccountRepository accountRepository;

    private AccountEligibilityValidator validator;

    @BeforeEach
    void setUp() {
        validator = new AccountEligibilityValidator(accountRepository);
    }

    @Test
    void acceptsTransferBetweenActiveKycCheckedAccounts() {
        when(accountRepository.findByIds(SOURCE_ID, TARGET_ID))
                .thenReturn(Flux.just(account(SOURCE_ID, AccountStatus.ACTIVE, true), account(TARGET_ID, AccountStatus.ACTIVE, true)));

        StepVerifier.create(validator.validateTransferAccounts(SOURCE_ID, TARGET_ID))
                .expectNext(new ValidationResult(true, null))
                .verifyComplete();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rejectedTransfers")
    void rejectsTransferWhenAnAccountIsNotEligible(
            String caseName, Account source, Account target, String expectedReason) {
        when(accountRepository.findByIds(SOURCE_ID, TARGET_ID)).thenReturn(Flux.fromStream(Stream.of(source, target).filter(Objects::nonNull)));

        StepVerifier.create(validator.validateTransferAccounts(SOURCE_ID, TARGET_ID))
                .expectNext(new ValidationResult(false, expectedReason))
                .verifyComplete();
    }

    @Test
    void rejectsTransferWhenNeitherAccountExists() {
        when(accountRepository.findByIds(SOURCE_ID, TARGET_ID)).thenReturn(Flux.empty());

        StepVerifier.create(validator.validateTransferAccounts(SOURCE_ID, TARGET_ID))
                .expectNext(new ValidationResult(false, "SOURCE_ACCOUNT_NOT_FOUND"))
                .verifyComplete();
    }

    @Test
    void reportsSourceFailureBeforeTargetFailure() {
        when(accountRepository.findByIds(SOURCE_ID, TARGET_ID))
                .thenReturn(Flux.just(account(SOURCE_ID, AccountStatus.SUSPENDED, true), account(TARGET_ID, AccountStatus.CLOSED, true)));

        StepVerifier.create(validator.validateTransferAccounts(SOURCE_ID, TARGET_ID))
                .expectNext(new ValidationResult(false, "SOURCE_ACCOUNT_SUSPENDED"))
                .verifyComplete();
    }

    @Test
    void failsWhenTransferAccountIdsAreMissing() {
        StepVerifier.create(validator.validateTransferAccounts(null, TARGET_ID))
                .expectErrorMessage("Transfer source and target account IDs are required")
                .verify();
        StepVerifier.create(validator.validateTransferAccounts(SOURCE_ID, null))
                .expectErrorMessage("Transfer source and target account IDs are required")
                .verify();
    }

    static Stream<Arguments> rejectedTransfers() {
        Account activeSource = account(SOURCE_ID, AccountStatus.ACTIVE, true);
        Account activeTarget = account(TARGET_ID, AccountStatus.ACTIVE, true);
        return Stream.of(
                Arguments.of("source not found", null, activeTarget, "SOURCE_ACCOUNT_NOT_FOUND"),
                Arguments.of("target not found", activeSource, null, "TARGET_ACCOUNT_NOT_FOUND"),
                Arguments.of("source suspended", account(SOURCE_ID, AccountStatus.SUSPENDED, true), activeTarget, "SOURCE_ACCOUNT_SUSPENDED"),
                Arguments.of("source closed", account(SOURCE_ID, AccountStatus.CLOSED, true), activeTarget, "SOURCE_ACCOUNT_CLOSED"),
                Arguments.of("source kyc not checked", account(SOURCE_ID, AccountStatus.ACTIVE, false), activeTarget, "SOURCE_KYC_NOT_CHECKED"),
                Arguments.of("target suspended", activeSource, account(TARGET_ID, AccountStatus.SUSPENDED, true), "TARGET_ACCOUNT_SUSPENDED"),
                Arguments.of("target closed", activeSource, account(TARGET_ID, AccountStatus.CLOSED, true), "TARGET_ACCOUNT_CLOSED"),
                Arguments.of("target kyc not checked", activeSource, account(TARGET_ID, AccountStatus.ACTIVE, false), "TARGET_KYC_NOT_CHECKED"));
    }

    private static Account account(UUID id, AccountStatus status, boolean kycChecked) {
        return Account.builder().id(id).status(status).kycChecked(kycChecked).build();
    }
}
