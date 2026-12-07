package com.cflt.account.lab.kafka.account;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.cflt.account.lab.dto.AccountDto;
import com.cflt.account.lab.dto.AccountNumberFormatter;
import com.cflt.account.lab.enums.AccountStatus;
import com.cflt.account.lab.enums.AccountType;

import net.datafaker.Faker;

@Service
public class AccountGeneratorService {

	private static final Logger LOGGER = LoggerFactory.getLogger(AccountGeneratorService.class);

	private static final ThreadLocal<Faker> FAKER = ThreadLocal.withInitial(() -> new Faker(Locale.US));

	private final AtomicLong accountSequence = new AtomicLong(100_000_000L);

	private final AccountService accountService;

	private static final String CUSTOMER_PREFIX = "CUST-";
	private static final String BRANCH_PREFIX = "BR";
	private static final String AUDIT_USER = "SYSTEM";
	private static final String DEFAULT_COUNTRY_CODE = "DE";
	private static final String EMAIL_DOMAIN = "@gmail.com";
	private static final String MOBILE_COUNTRY_CODE = "+91";

	public AccountGeneratorService(AccountService accountService) {
		this.accountService = accountService;
	}

	public AccountDto generateAccount() {
		return generateAccount(nextAccountNumber());
	}

	public AccountDto generateAccountPreview() {
		return generateAccount(AccountNumberFormatter.format(0));
	}

	public String nextAccountNumber() {
		return AccountNumberFormatter.format(reservedSequence(1));
	}

	public List<AccountDto> generateAccounts(int count) {
		if (count < 0) {
			throw new IllegalArgumentException("count must not be negative");
		}
		if (count == 0) {
			return List.of();
		}

		long firstSequence = reservedSequence(count);
		return IntStream.range(0, count)
				.mapToObj(index -> generateAccount(AccountNumberFormatter.format(firstSequence + index))).toList();
	}

	private long reservedSequence(int count) {
		long persistedMax = accountService.getMaxAccountSequence();
		long lastReserved = accountSequence
				.updateAndGet(current -> Math.addExact(Math.max(current, persistedMax), count));
		return lastReserved - count + 1;
	}

	private AccountDto generateAccount(String accountNumber) {

		ThreadLocalRandom random = ThreadLocalRandom.current();

		AccountType accountType = pick(AccountType.values());
		AccountStatus accountStatus = randomStatus(random);

		String firstName = faker().name().firstName();
		String lastName = faker().name().lastName();

		LocalDate openedDate = generateOpenedDate(random);
		Instant createdAt = openedDate.atStartOfDay().toInstant(ZoneOffset.UTC);
		Instant updatedAt = randomInstant(createdAt, Instant.now());
		Instant lastTransactionAt = randomInstant(createdAt, updatedAt);

		BigDecimal overdraftLimit = calculateOverdraft(accountType, random);

		BigDecimal balance = calculateBalance(accountStatus, random);

		BigDecimal availableBalance = calculateAvailableBalance(balance, overdraftLimit, accountStatus);

		String customerId = generateCustomerId();
		String customerName = firstName + " " + lastName;

		AccountDto accountDto = new AccountDto(UUID.randomUUID().toString(), accountNumber, customerId, customerName,
				accountType, accountStatus, faker().money().currencyCode(), balance, availableBalance, overdraftLimit,
				interestRateFor(accountType, random), generateBranchCode(), faker().finance().bic(),
				randomIban(DEFAULT_COUNTRY_CODE), generateEmail(firstName, lastName, random),
				generateMobileNumber(random), openedDate, determineClosedDate(accountStatus, updatedAt), createdAt,
				updatedAt, lastTransactionAt, AUDIT_USER, AUDIT_USER);

		LOGGER.debug("Generated accountNumber={}, customerId={}, type={}, status={}", accountNumber, customerId,
				accountType, accountStatus);

		return accountDto;
	}

	// ==========================================================
	// Account Data Helpers
	// ==========================================================

	private LocalDate generateOpenedDate(ThreadLocalRandom random) {
		return LocalDate.now().minusDays(random.nextLong(1, 3650));
	}

	private String generateCustomerId() {
		return CUSTOMER_PREFIX + randomDigits(8, true);
	}

	private String generateBranchCode() {
		return BRANCH_PREFIX + randomDigits(4, false);
	}

	private LocalDate determineClosedDate(AccountStatus status, Instant updatedAt) {

		return status == AccountStatus.CLOSED ? updatedAt.atZone(ZoneOffset.UTC).toLocalDate() : null;
	}

	// ==========================================================
	// Financial Helpers
	// ==========================================================

	private BigDecimal calculateOverdraft(AccountType type, ThreadLocalRandom random) {

		if (type != AccountType.CURRENT) {
			return BigDecimal.ZERO.setScale(2);
		}

		return BigDecimal.valueOf(random.nextLong(0, 5_000_001), 2);
	}

	private BigDecimal calculateBalance(AccountStatus status, ThreadLocalRandom random) {

		if (status == AccountStatus.CLOSED) {
			return BigDecimal.ZERO.setScale(2);
		}

		return BigDecimal.valueOf(random.nextLong(0, 1_000_000_001), 2);
	}

	private BigDecimal calculateAvailableBalance(BigDecimal balance, BigDecimal overdraft, AccountStatus status) {

		if (status == AccountStatus.CLOSED || status == AccountStatus.FROZEN || status == AccountStatus.SUSPENDED) {

			return BigDecimal.ZERO.setScale(2);
		}

		return balance.add(overdraft);
	}

	// ==========================================================
	// Customer Helpers
	// ==========================================================

	private String generateEmail(String firstName, String lastName, ThreadLocalRandom random) {

		return (firstName + "." + lastName).toLowerCase(Locale.ROOT).replaceAll("[^a-z.]", "") + random.nextInt(10, 999)
				+ EMAIL_DOMAIN;
	}

	private String generateMobileNumber(ThreadLocalRandom random) {

		return MOBILE_COUNTRY_CODE + (6 + random.nextInt(4)) + randomDigits(9, false);
	}

	private Faker faker() {
		return FAKER.get();
	}

	// ==========================================================
	// Existing Helper Methods
	// ==========================================================

	private static AccountStatus randomStatus(ThreadLocalRandom r) {

		int roll = r.nextInt(100);

		if (roll < 70)
			return AccountStatus.ACTIVE;
		if (roll < 80)
			return AccountStatus.PENDING;
		if (roll < 87)
			return AccountStatus.DORMANT;
		if (roll < 92)
			return AccountStatus.FROZEN;
		if (roll < 96)
			return AccountStatus.SUSPENDED;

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

		ThreadLocalRandom random = ThreadLocalRandom.current();

		StringBuilder sb = new StringBuilder(length);

		for (int i = 0; i < length; i++) {
			sb.append(i == 0 && nonZeroFirst ? random.nextInt(1, 10) : random.nextInt(10));
		}

		return sb.toString();
	}

	private static String randomIban(String country) {
		String bban = randomDigits(18, false);
		String rearranged = bban + toNumeric(country) + "00";
		int check = 98 - new BigInteger(rearranged).mod(BigInteger.valueOf(97)).intValue();
		return country + String.format("%02d", check) + bban;
	}

	private static String toNumeric(String letters) {
		StringBuilder sb = new StringBuilder();
		for (char c : letters.toCharArray()) {
			sb.append(Character.getNumericValue(c));
		}
		return sb.toString();
	}
}