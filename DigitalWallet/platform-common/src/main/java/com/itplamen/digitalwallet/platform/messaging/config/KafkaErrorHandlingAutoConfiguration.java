package com.itplamen.digitalwallet.platform.messaging.config;

import com.itplamen.digitalwallet.platform.messaging.recovery.FailedEventRecovery;
import com.itplamen.digitalwallet.platform.messaging.recovery.KafkaListenerRecoveryPostProcessor;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

import java.time.Duration;

@AutoConfiguration
public class KafkaErrorHandlingAutoConfiguration {

    private static final String DEAD_LETTER_SUFFIX = "-dlt";
    private static final int ANY_PARTITION = -1;
    private static final int DEAD_LETTER_PARTITIONS = 3;

    @Bean
    FailedEventRecovery failedEventRecovery(
            KafkaTemplate<?, ?> kafkaTemplate,
            @Value("${messaging.retry.initial-interval:500ms}") Duration initialInterval,
            @Value("${messaging.retry.max-retries:5}") int maxRetries) {
        DeadLetterPublishingRecoverer deadLetterPublisher = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, error) -> new TopicPartition(record.topic() + DEAD_LETTER_SUFFIX, ANY_PARTITION));
        return new FailedEventRecovery(deadLetterPublisher, initialInterval, maxRetries);
    }

    @Bean
    static KafkaListenerRecoveryPostProcessor kafkaListenerRecoveryPostProcessor(
            ObjectProvider<FailedEventRecovery> failedEventRecovery) {
        return new KafkaListenerRecoveryPostProcessor(failedEventRecovery);
    }

    @Bean
    @ConditionalOnProperty("outbox.topic")
    NewTopic deadLetterTopic(@Value("${outbox.topic}") String topic) {
        return TopicBuilder.name(topic + DEAD_LETTER_SUFFIX)
                .partitions(DEAD_LETTER_PARTITIONS)
                .replicas(1)
                .build();
    }
}
