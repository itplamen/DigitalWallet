package com.itplamen.digitalwallet.platform.inbox.config;

import com.itplamen.digitalwallet.platform.inbox.entity.InboxMessage;
import com.itplamen.digitalwallet.platform.inbox.repository.InboxMessageRepository;
import com.itplamen.digitalwallet.platform.inbox.service.InboxMessageProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurationPackage;
import org.springframework.context.annotation.Bean;
import org.springframework.transaction.reactive.TransactionalOperator;

@AutoConfiguration(beforeName = "org.springframework.boot.data.r2dbc.autoconfigure.DataR2dbcRepositoriesAutoConfiguration")
@AutoConfigurationPackage(basePackageClasses = {InboxMessage.class, InboxMessageRepository.class})
public class InboxAutoConfiguration {

    @Bean
    InboxMessageProcessor inboxMessageProcessor(
            InboxMessageRepository inboxMessageRepository,
            TransactionalOperator transactionalOperator) {
        return new InboxMessageProcessor(inboxMessageRepository, transactionalOperator);
    }
}
