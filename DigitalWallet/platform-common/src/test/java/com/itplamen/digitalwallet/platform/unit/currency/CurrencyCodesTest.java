package com.itplamen.digitalwallet.platform.unit.currency;

import com.itplamen.digitalwallet.platform.currency.CurrencyCodes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class CurrencyCodesTest {

    @ParameterizedTest
    @ValueSource(strings = {"EUR", "eur", "Usd", "gBP"})
    void acceptsThreeLetterCodesInAnyCase(String currency) {
        assertThat(CurrencyCodes.isValid(currency)).isTrue();
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {" ", "EU", "EURO", "E1R", "12E", "EU ", " EUR", "€UR"})
    void rejectsAnythingThatIsNotExactlyThreeLetters(String currency) {
        assertThat(CurrencyCodes.isValid(currency)).isFalse();
    }

    @Test
    void normalizesToUpperCase() {
        assertThat(CurrencyCodes.normalize("eur")).isEqualTo("EUR");
        assertThat(CurrencyCodes.normalize("Usd")).isEqualTo("USD");
        assertThat(CurrencyCodes.normalize("GBP")).isEqualTo("GBP");
    }

    @Test
    void normalizesIndependentlyOfTheDefaultLocale() {
        java.util.Locale original = java.util.Locale.getDefault();
        try {
            java.util.Locale.setDefault(java.util.Locale.forLanguageTag("tr-TR"));
            assertThat(CurrencyCodes.normalize("eur")).isEqualTo("EUR");
            assertThat(CurrencyCodes.normalize("idr")).isEqualTo("IDR");
        } finally {
            java.util.Locale.setDefault(original);
        }
    }

    @Test
    void exposesTheSameRuleAsARegexForBeanValidation() {
        assertThat("EUR".matches(CurrencyCodes.REGEX)).isTrue();
        assertThat("EURO".matches(CurrencyCodes.REGEX)).isFalse();
    }
}
