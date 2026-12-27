package com.itplamen.digitalwallet.transfer.unit.dto;

import com.itplamen.digitalwallet.transfer.dto.TransferRequest;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class TransferRequestValidationTest {

    private static final UUID SOURCE = UUID.randomUUID();
    private static final UUID TARGET = UUID.randomUUID();

    private static ValidatorFactory validatorFactory;
    private static Validator validator;

    @BeforeAll
    static void createValidator() {
        validatorFactory = Validation.buildDefaultValidatorFactory();
        validator = validatorFactory.getValidator();
    }

    @AfterAll
    static void closeValidator() {
        validatorFactory.close();
    }

    @Test
    void acceptsValidRequest() {
        assertThat(messages(new TransferRequest(SOURCE, TARGET, new BigDecimal("10.50"), "EUR"))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"0.00000001", "99999999999.99999999", "1"})
    void acceptsAmountsWithinLimits(String amount) {
        assertThat(messages(new TransferRequest(SOURCE, TARGET, new BigDecimal(amount), "EUR"))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"eur", "EUR", "Eur"})
    void acceptsThreeLetterCurrencyInAnyCase(String currency) {
        assertThat(messages(new TransferRequest(SOURCE, TARGET, BigDecimal.TEN, currency))).isEmpty();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidRequests")
    void rejectsInvalidRequest(String caseName, TransferRequest request, String expectedMessage) {
        assertThat(messages(request)).contains(expectedMessage);
    }

    static Stream<Arguments> invalidRequests() {
        return Stream.of(
                Arguments.of("missing source account", new TransferRequest(null, TARGET, BigDecimal.TEN, "EUR"),
                        "Source account ID is required"),
                Arguments.of("missing target account", new TransferRequest(SOURCE, null, BigDecimal.TEN, "EUR"),
                        "Target account ID is required"),
                Arguments.of("same source and target account", new TransferRequest(SOURCE, SOURCE, BigDecimal.TEN, "EUR"),
                        "Source and target accounts must be different"),
                Arguments.of("missing amount", new TransferRequest(SOURCE, TARGET, null, "EUR"),
                        "Amount is required"),
                Arguments.of("zero amount", new TransferRequest(SOURCE, TARGET, BigDecimal.ZERO, "EUR"),
                        "Amount must be positive"),
                Arguments.of("negative amount", new TransferRequest(SOURCE, TARGET, new BigDecimal("-1"), "EUR"),
                        "Amount must be positive"),
                Arguments.of("too many integer digits", new TransferRequest(SOURCE, TARGET, new BigDecimal("123456789012"), "EUR"),
                        "Amount must have at most 11 integer digits and 8 decimal places"),
                Arguments.of("too many decimal places", new TransferRequest(SOURCE, TARGET, new BigDecimal("1.123456789"), "EUR"),
                        "Amount must have at most 11 integer digits and 8 decimal places"),
                Arguments.of("missing currency", new TransferRequest(SOURCE, TARGET, BigDecimal.TEN, null),
                        "Currency is required"),
                Arguments.of("blank currency", new TransferRequest(SOURCE, TARGET, BigDecimal.TEN, " "),
                        "Currency is required"),
                Arguments.of("two-letter currency", new TransferRequest(SOURCE, TARGET, BigDecimal.TEN, "EU"),
                        "Currency must be a 3-letter code"),
                Arguments.of("four-letter currency", new TransferRequest(SOURCE, TARGET, BigDecimal.TEN, "EURO"),
                        "Currency must be a 3-letter code"),
                Arguments.of("currency with digits", new TransferRequest(SOURCE, TARGET, BigDecimal.TEN, "E1R"),
                        "Currency must be a 3-letter code"));
    }

    private List<String> messages(TransferRequest request) {
        return validator.validate(request).stream().map(ConstraintViolation::getMessage).toList();
    }
}
