package com.itplamen.digitalwallet.platform.outbox.config;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.producer.KafkaEventProducer;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import com.itplamen.digitalwallet.platform.outbox.service.OutboxMessageWriter;
import com.itplamen.digitalwallet.platform.outbox.worker.OutboxPoller;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurationPackage;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;

@AutoConfiguration(beforeName = "org.springframework.boot.data.r2dbc.autoconfigure.DataR2dbcRepositoriesAutoConfiguration")
@AutoConfigurationPackage(basePackageClasses = {OutboxMessage.class, OutboxMessageRepository.class})
public class OutboxAutoConfiguration {

    @Bean
    OutboxMessageWriter outboxMessageWriter(ObjectMapper objectMapper, OutboxMessageRepository outboxMessageRepository) {
        return new OutboxMessageWriter(objectMapper, outboxMessageRepository);
    }

    @Bean
    @ConditionalOnProperty("outbox.topic")
    KafkaEventProducer kafkaEventProducer(KafkaTemplate<String, String> kafkaTemplate) {
        return new KafkaEventProducer(kafkaTemplate);
    }

    @Bean
    @ConditionalOnProperty("outbox.topic")
    OutboxPoller outboxPoller(
            OutboxMessageRepository outboxMessageRepository,
            KafkaEventProducer kafkaEventProducer,
            @Value("${outbox.topic}") String topic) {
        return new OutboxPoller(outboxMessageRepository, kafkaEventProducer, topic);
    }
}
