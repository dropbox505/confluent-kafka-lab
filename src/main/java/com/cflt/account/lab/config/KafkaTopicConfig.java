package com.cflt.account.lab.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import com.cflt.account.lab.kafka.KafkaTopicProperties;

@Configuration
@RequiredArgsConstructor
public class KafkaTopicConfig {

    private final KafkaTopicProperties topicProperties;

    @Bean
    public NewTopic accountsTopic() {
        return TopicBuilder.name(topicProperties.getAccounts())
                .partitions(topicProperties.getPartitions())
                .replicas(topicProperties.getReplicas())
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,
                        Integer.toString(topicProperties.getMinInSyncReplicas()))
                .build();
    }

    @Bean
    public NewTopic notificationTopic() {
        return TopicBuilder.name(topicProperties.getNotification())
                .partitions(topicProperties.getPartitions())
                .replicas(topicProperties.getReplicas())
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,
                        Integer.toString(topicProperties.getMinInSyncReplicas()))
                .build();
    }

    @Bean
    public NewTopic auditTopic() {
        return TopicBuilder.name(topicProperties.getAudit())
                .partitions(topicProperties.getPartitions())
                .replicas(topicProperties.getReplicas())
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,
                        Integer.toString(topicProperties.getMinInSyncReplicas()))
                .build();
    }

    // ─── Dead-Letter Queue Topics ──────────────────────────────────────────────

    @Bean
    public NewTopic accountsDeadLetterTopic() {
        return TopicBuilder.name(topicProperties.getAccountsDlt())
                .partitions(topicProperties.getPartitions())
                .replicas(topicProperties.getReplicas())
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,
                        Integer.toString(topicProperties.getMinInSyncReplicas()))
                .build();
    }

    @Bean
    public NewTopic accountRetryTopic() {
        return TopicBuilder.name(topicProperties.getAccountsRetry())
                .partitions(topicProperties.getPartitions())
                .replicas(topicProperties.getReplicas())
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG,
                        Integer.toString(topicProperties.getMinInSyncReplicas()))
                .build();
    }
}
