package com.itplamen.digitalwallet.transfer.integration;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

@TestConfiguration(proxyBeanMethods = false)
class EventTopicsConfiguration {

    @Bean
    NewTopic walletEventsTopic() {
        return TopicBuilder.name(AbstractTransferKafkaIntegrationTest.WALLET_EVENTS_TOPIC).partitions(1).replicas(1).build();
    }

    @Bean
    NewTopic accountEventsTopic() {
        return TopicBuilder.name(AbstractTransferKafkaIntegrationTest.ACCOUNT_EVENTS_TOPIC).partitions(1).replicas(1).build();
    }
}
