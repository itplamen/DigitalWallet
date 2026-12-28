package com.itplamen.digitalwallet.wallet.integration;

import com.itplamen.digitalwallet.wallet.TestcontainersConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class WalletServiceApplicationTests {

    @Test
    void contextLoads() {
    }

}
