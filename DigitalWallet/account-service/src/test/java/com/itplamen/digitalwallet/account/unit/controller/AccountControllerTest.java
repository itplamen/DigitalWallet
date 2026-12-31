package com.itplamen.digitalwallet.account.unit.controller;

import com.itplamen.digitalwallet.account.controller.AccountController;
import com.itplamen.digitalwallet.account.entity.AccountStatus;
import com.itplamen.digitalwallet.account.mapper.AccountMapperImpl;
import com.itplamen.digitalwallet.account.service.AccountService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webflux.test.autoconfigure.WebFluxTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.UUID;

import static org.mockito.Mockito.when;

@WebFluxTest(AccountController.class)
@Import(AccountMapperImpl.class)
class AccountControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockitoBean
    private AccountService accountService;

    @Test
    void reportsAConcurrentStatusUpdateAsConflict() {
        UUID accountId = UUID.randomUUID();
        when(accountService.updateStatus(accountId, AccountStatus.SUSPENDED))
                .thenReturn(Mono.error(new OptimisticLockingFailureException("stale version")));

        webTestClient.put().uri("/api/v1/accounts/{id}/status", accountId)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("status", "SUSPENDED"))
                .exchange()
                .expectStatus().isEqualTo(409)
                .expectBody()
                .jsonPath("$.detail")
                .isEqualTo("Account changed during this request. Read the latest account state and retry.");
    }
}
