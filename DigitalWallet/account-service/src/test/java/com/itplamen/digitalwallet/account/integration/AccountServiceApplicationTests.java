package com.itplamen.digitalwallet.account.integration;

import com.itplamen.digitalwallet.account.TestcontainersConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class AccountServiceApplicationTests {

    @Test
    void contextLoads() {
    }

}
