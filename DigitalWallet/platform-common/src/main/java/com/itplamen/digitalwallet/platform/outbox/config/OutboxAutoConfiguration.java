package com.itplamen.digitalwallet.platform.outbox.config;

import com.itplamen.digitalwallet.platform.outbox.entity.OutboxMessage;
import com.itplamen.digitalwallet.platform.outbox.repository.OutboxMessageRepository;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurationPackage;

@AutoConfiguration(beforeName = "org.springframework.boot.data.r2dbc.autoconfigure.DataR2dbcRepositoriesAutoConfiguration")
@AutoConfigurationPackage(basePackageClasses = {OutboxMessage.class, OutboxMessageRepository.class})
public class OutboxAutoConfiguration {
}
