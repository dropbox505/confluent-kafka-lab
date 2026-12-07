package com.cflt.account.lab.dto;

import java.util.Locale;

public final class AccountNumberFormatter {

    private static final String PREFIX = "ACCT-";

    private AccountNumberFormatter() {
    }

    public static String format(long sequence) {
        if (sequence < 0) {
            throw new IllegalArgumentException("Account sequence must not be negative");
        }
        return PREFIX + String.format(Locale.ROOT, "%09d", sequence);
    }
}
