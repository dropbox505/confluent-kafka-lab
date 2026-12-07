package com.cflt.account.lab.repository;

public record DlqRetryRecord(
		long id,
		String eventId,
		String originalTopic,
		int originalPartition,
		long originalOffset,
		String originalKey,
		int retryCount,
		int maxRetryCount,
		int publishAttempt,
		byte[] payload,
		String headersJson) {
}
