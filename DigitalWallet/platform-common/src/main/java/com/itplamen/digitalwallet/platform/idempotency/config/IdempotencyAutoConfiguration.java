package com.itplamen.digitalwallet.platform.idempotency.config;

import com.itplamen.digitalwallet.platform.idempotency.entity.IdempotencyKey;
import com.itplamen.digitalwallet.platform.idempotency.repository.IdempotencyKeyRepository;
import com.itplamen.digitalwallet.platform.idempotency.service.IdempotentExecutor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurationPackage;
import org.springframework.context.annotation.Bean;
import org.springframework.transaction.reactive.TransactionalOperator;
import tools.jackson.databind.ObjectMapper;

@AutoConfiguration(beforeName = "org.springframework.boot.data.r2dbc.autoconfigure.DataR2dbcRepositoriesAutoConfiguration")
@AutoConfigurationPackage(basePackageClasses = {IdempotencyKey.class, IdempotencyKeyRepository.class})
public class IdempotencyAutoConfiguration {

    @Bean
    IdempotentExecutor idempotentExecutor(
            ObjectMapper objectMapper,
            TransactionalOperator transactionalOperator,
            IdempotencyKeyRepository idempotencyKeyRepository) {
        return new IdempotentExecutor(objectMapper, transactionalOperator, idempotencyKeyRepository);
    }
}
