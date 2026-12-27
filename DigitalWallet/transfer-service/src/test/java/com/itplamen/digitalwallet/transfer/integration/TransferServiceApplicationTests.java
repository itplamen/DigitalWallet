package com.itplamen.digitalwallet.transfer.integration;

import com.itplamen.digitalwallet.transfer.TestcontainersConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class TransferServiceApplicationTests {

    @Test
    void contextLoads() {
    }

}
