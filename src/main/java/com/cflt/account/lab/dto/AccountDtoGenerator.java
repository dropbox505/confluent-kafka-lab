package com.cflt.account.lab.dto;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;

import net.datafaker.Faker;



/**
 * Generates random but internally consistent {@link AccountDto} instances.
 */
public final class AccountDtoGenerator {

    // Faker is not guaranteed thread-safe, so keep one instance per thread (US English locale)
    private static final ThreadLocal<Faker> FAKER = ThreadLocal.withInitial(() -> new Faker(Locale.US));
    private static final AtomicLong ACCOUNT_SEQ = new AtomicLong(100_000_000L);

    private AccountDtoGenerator() {
    }

    public static AccountDto generate() {
        ThreadLocalRandom r = ThreadLocalRandom.current();

        AccountType type = pick(AccountType.values());
        AccountStatus status = randomStatus(r);
        String firstName = FAKER.get().name().firstName();
        String lastName = FAKER.get().name().lastName();

        // Dates: opened within the last 10 years; everything else follows from it
        LocalDate openedDate = LocalDate.now().minusDays(r.nextLong(1, 3650));
        Instant createdAt = openedDate.atStartOfDay().toInstant(ZoneOffset.UTC);
        Instant now = Instant.now();
        Instant updatedAt = randomInstant(createdAt, now);
        Instant lastTransactionAt = randomInstant(createdAt, updatedAt);
        LocalDate closedDate = status == AccountStatus.CLOSED
                ? updatedAt.atZone(ZoneOffset.UTC).toLocalDate()
                : null;

        // Money: derived from type and status so the numbers make sense together
        BigDecimal overdraft = type == AccountType.CURRENT
                ? BigDecimal.valueOf(r.nextLong(0, 5_000_001), 2) // up to 50,000.00
                : BigDecimal.ZERO.setScale(2);
        BigDecimal balance = status == AccountStatus.CLOSED
                ? BigDecimal.ZERO.setScale(2)
                : BigDecimal.valueOf(r.nextLong(0, 1_000_000_001), 2); // up to 10,000,000.00
        BigDecimal available = (status == AccountStatus.FROZEN || status == AccountStatus.CLOSED
                || status == AccountStatus.SUSPENDED)
                        ? BigDecimal.ZERO.setScale(2)
                        : balance.add(overdraft);

        String accountNumber = AccountNumberFormatter.format(ACCOUNT_SEQ.incrementAndGet());
        String audit = "system";

        return new AccountDto(
        		"ACCT-" + randomDigits(8, true),
                accountNumber,
                "CUST-" + randomDigits(8, true),
                firstName + " " + lastName,
                type,
                status,
                FAKER.get().money().currencyCode(),
                balance,
                available,
                overdraft,
                interestRateFor(type, r),
                "BR" + randomDigits(4, false),
                FAKER.get().finance().bic(),
                randomIban("DE"),
                (firstName + "." + lastName).toLowerCase(Locale.ROOT).replaceAll("[^a-z.]", "")
                        + r.nextInt(10, 999) + "@gmail.com",
                "+91" + (6 + r.nextInt(4)) + randomDigits(9, false),
                openedDate,
                closedDate,
                createdAt,
                updatedAt,
                lastTransactionAt,
                audit,
                audit);
    }

    public static List<AccountDto> generate(int count) {
        return Stream.generate(AccountDtoGenerator::generate).limit(count).toList();
    }

    // ---------- helpers ----------

    private static AccountStatus randomStatus(ThreadLocalRandom r) {
        int roll = r.nextInt(100);
        if (roll < 70) return AccountStatus.ACTIVE;
        if (roll < 80) return AccountStatus.PENDING;
        if (roll < 87) return AccountStatus.DORMANT;
        if (roll < 92) return AccountStatus.FROZEN;
        if (roll < 96) return AccountStatus.SUSPENDED;
        return AccountStatus.CLOSED;
    }

    private static BigDecimal interestRateFor(AccountType type, ThreadLocalRandom r) {
        return switch (type) {
            case SAVINGS -> rate(r, 2.5, 4.5);
            case CURRENT -> BigDecimal.ZERO.setScale(2);
            case FIXED_DEPOSIT -> rate(r, 5.0, 7.5);
            case RECURRING_DEPOSIT -> rate(r, 5.0, 7.0);
            case LOAN -> rate(r, 8.0, 14.0);
            case CREDIT_CARD -> rate(r, 24.0, 42.0);
        };
    }

    private static BigDecimal rate(ThreadLocalRandom r, double min, double max) {
        return BigDecimal.valueOf(r.nextDouble(min, max)).setScale(2, RoundingMode.HALF_UP);
    }

    private static Instant randomInstant(Instant from, Instant to) {
        long start = from.toEpochMilli();
        long end = to.toEpochMilli();
        if (end <= start) {
            return from;
        }
        return Instant.ofEpochMilli(ThreadLocalRandom.current().nextLong(start, end));
    }

    private static <T> T pick(T[] items) {
        return items[ThreadLocalRandom.current().nextInt(items.length)];
    }

    private static String randomDigits(int length, boolean nonZeroFirst) {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        StringBuilder sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            sb.append(i == 0 && nonZeroFirst ? r.nextInt(1, 10) : r.nextInt(10));
        }
        return sb.toString();
    }

    /** Builds a German-format IBAN with a valid mod-97 checksum: DE + 2 check digits + 18 digits. */
    private static String randomIban(String country) {
        String bban = randomDigits(18, false);
        // Move country code + "00" to the end, convert letters to numbers (A=10 ... Z=35)
        String rearranged = bban + toNumeric(country) + "00";
        int check = 98 - new BigInteger(rearranged).mod(BigInteger.valueOf(97)).intValue();
        return country + String.format("%02d", check) + bban;
    }

    private static String toNumeric(String letters) {
        StringBuilder sb = new StringBuilder();
        for (char c : letters.toCharArray()) {
            sb.append(Character.getNumericValue(c)); // 'A' -> 10 ... 'Z' -> 35
        }
        return sb.toString();
    }
}