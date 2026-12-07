package com.cflt.account.lab.kafka.notification;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import com.cflt.account.lab.dto.NotificationEvent;
import com.cflt.account.lab.exception.KafkaPublishException;
import com.cflt.account.lab.kafka.KafkaTopicProperties;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class NotificationProducerService {

    private final KafkaTemplate<String, NotificationEvent> notificationKafkaTemplate;
    private final KafkaTopicProperties topicProperties;

    public NotificationProducerService(
            @Qualifier("notificationKafkaTemplate") KafkaTemplate<String, NotificationEvent> notificationKafkaTemplate,
            KafkaTopicProperties topicProperties) {
        this.notificationKafkaTemplate = notificationKafkaTemplate;
        this.topicProperties = topicProperties;
    }

    public void publish(NotificationEvent event) {
        Message<NotificationEvent> message = MessageBuilder
                .withPayload(event)
                .setHeader(KafkaHeaders.TOPIC, topicProperties.getNotification())
                .setHeader(KafkaHeaders.KEY, event.accountId())
                .setHeader("eventId", event.eventId())
                .setHeader("eventType", event.eventType().name())
                .setHeader("correlationId", event.correlationId())
                .setHeader("occurredAt", event.occurredAt().toString())
                .setHeader("channel", event.channel().name())
                .build();
        try {
            notificationKafkaTemplate.send(message).get(30, TimeUnit.SECONDS);
            log.debug("Published notification event eventId={} eventType={} accountId={}",
                    event.eventId(), event.eventType(), event.accountId());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new KafkaPublishException("Interrupted while publishing notification event", ex);
        } catch (ExecutionException | TimeoutException ex) {
            throw new KafkaPublishException(
                    "Failed to publish notification event eventId=" + event.eventId(), ex);
        }
    }
}
