package com.itplamen.digitalwallet.platform.currency;

import java.util.Locale;
import java.util.regex.Pattern;

public final class CurrencyCodes {

    public static final String REGEX = "[A-Za-z]{3}";

    private static final Pattern PATTERN = Pattern.compile(REGEX);

    private CurrencyCodes() { }

    public static boolean isValid(String currency) {
        return currency != null && PATTERN.matcher(currency).matches();
    }

    public static String normalize(String currency) {
        return currency.toUpperCase(Locale.ROOT);
    }
}
