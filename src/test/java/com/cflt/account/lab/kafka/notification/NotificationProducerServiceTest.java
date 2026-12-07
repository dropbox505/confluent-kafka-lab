package com.cflt.account.lab.kafka.notification;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.Message;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.enums.NotificationChannel;
import com.cflt.account.lab.enums.NotificationEventType;
import com.cflt.account.lab.exception.KafkaPublishException;
import com.cflt.account.lab.kafka.KafkaTopicProperties;
import com.cflt.account.lab.kafka.notification.NotificationProducerService;

class NotificationProducerServiceTest {

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, NotificationEvent> template = mock(KafkaTemplate.class);
    private final KafkaTopicProperties topics = new KafkaTopicProperties();

    private NotificationProducerService service;

    @BeforeEach
    void setUp() {
        service = new NotificationProducerService(template, topics);
    }

    // ── All 5 custom headers are set correctly ────────────────────────────

    @Test
    void setsAllRequiredKafkaHeadersOnPublish() throws Exception {
        NotificationEvent event = notificationEvent("evt-h1", "corr-h1", NotificationChannel.EMAIL);
        SendResult<String, NotificationEvent> result = sendResult();
        CompletableFuture<SendResult<String, NotificationEvent>> future =
                CompletableFuture.completedFuture(result);
        when(template.send(any(Message.class))).thenReturn(future);

        service.publish(event);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Message<NotificationEvent>> captor = ArgumentCaptor.forClass(Message.class);
        org.mockito.Mockito.verify(template).send(captor.capture());
        Message<NotificationEvent> message = captor.getValue();

        assertThat(message.getHeaders().get("eventId")).isEqualTo("evt-h1");
        assertThat(message.getHeaders().get("eventType")).isEqualTo(event.eventType().name());
        assertThat(message.getHeaders().get("correlationId")).isEqualTo("corr-h1");
        assertThat(message.getHeaders().get("occurredAt")).isEqualTo(event.occurredAt().toString());
        assertThat(message.getHeaders().get("channel")).isEqualTo(NotificationChannel.EMAIL.name());
    }

    // ── Payload and routing key ───────────────────────────────────────────

    @Test
    void setsPayloadAndRoutingKey() throws Exception {
        NotificationEvent event = notificationEvent("evt-payload", "corr-payload", NotificationChannel.SMS);
        when(template.send(any(Message.class))).thenReturn(CompletableFuture.completedFuture(sendResult()));

        service.publish(event);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Message<NotificationEvent>> captor = ArgumentCaptor.forClass(Message.class);
        org.mockito.Mockito.verify(template).send(captor.capture());
        Message<NotificationEvent> message = captor.getValue();

        assertThat(message.getPayload()).isEqualTo(event);
        assertThat(message.getHeaders().get(org.springframework.kafka.support.KafkaHeaders.KEY))
                .isEqualTo(event.accountId());
    }

    // ── ExecutionException → KafkaPublishException ────────────────────────

    @Test
    void throwsKafkaPublishExceptionOnExecutionException() {
        NotificationEvent event = notificationEvent("evt-exec", "corr-exec", NotificationChannel.PUSH);
        CompletableFuture<SendResult<String, NotificationEvent>> failed =
                CompletableFuture.failedFuture(new ExecutionException("broker down", new RuntimeException()));
        when(template.send(any(Message.class))).thenReturn(failed);

        assertThatThrownBy(() -> service.publish(event))
                .isInstanceOf(KafkaPublishException.class)
                .hasMessageContaining("evt-exec");
    }

    // ── TimeoutException → KafkaPublishException ─────────────────────────

    @Test
    void throwsKafkaPublishExceptionOnTimeout() {
        NotificationEvent event = notificationEvent("evt-timeout", "corr-timeout", NotificationChannel.EMAIL);
        // Simulate a future that times out at the get(30, SECONDS) call
        @SuppressWarnings("unchecked")
        java.util.concurrent.Future<SendResult<String, NotificationEvent>> hangingFuture =
                mock(java.util.concurrent.Future.class);
        try {
            when(hangingFuture.get(30, TimeUnit.SECONDS))
                    .thenThrow(new TimeoutException("timed out"));
        } catch (Exception ignored) { /* stubbing throws checked exceptions */ }
        when(template.send(any(Message.class))).thenReturn(
                new CompletableFuture<>() {
                    @Override
                    public SendResult<String, NotificationEvent> get(long timeout, TimeUnit unit)
                            throws ExecutionException, InterruptedException, TimeoutException {
                        throw new TimeoutException("timed out after " + timeout + " " + unit);
                    }
                });

        assertThatThrownBy(() -> service.publish(event))
                .isInstanceOf(KafkaPublishException.class)
                .hasMessageContaining("evt-timeout");
    }

    // ── InterruptedException → interrupt flag restored + KafkaPublishException

    @Test
    void restoresInterruptFlagOnInterruptedExceptionAndThrows() {
        NotificationEvent event = notificationEvent("evt-interrupt", "corr-interrupt", NotificationChannel.SMS);
        when(template.send(any(Message.class))).thenReturn(
                new CompletableFuture<>() {
                    @Override
                    public SendResult<String, NotificationEvent> get(long timeout, TimeUnit unit)
                            throws InterruptedException {
                        throw new InterruptedException("interrupted");
                    }
                });

        assertThatThrownBy(() -> service.publish(event))
                .isInstanceOf(KafkaPublishException.class);

        // interrupt flag must be set so callers can detect it
        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        Thread.interrupted(); // clear flag to avoid leaking into next test
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    private static NotificationEvent notificationEvent(
            String eventId, String correlationId, NotificationChannel channel) {
        return new NotificationEvent(
                eventId, correlationId, NotificationEventType.ACCOUNT_ACTIVE,
                "acct-id-001", "ACCT-000000001", "CUST-10000001",
                "alice@example.com", "Alice", "+1-555-0001",
                channel, Instant.now(), Map.of());
    }

    private static SendResult<String, NotificationEvent> sendResult() {
        RecordMetadata meta = new RecordMetadata(
                new TopicPartition("notification-topic", 0), 0L, 0, 0L, 0, 0);
        ProducerRecord<String, NotificationEvent> producerRecord =
                new ProducerRecord<>("notification-topic", null);
        return new SendResult<>(producerRecord, meta);
    }
}
