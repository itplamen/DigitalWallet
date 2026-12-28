package com.itplamen.digitalwallet.wallet.unit.event;

import com.itplamen.digitalwallet.wallet.event.WalletEventType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class WalletEventTypeTest {

    @ParameterizedTest
    @CsvSource({
            "WALLET_DEBITED, WalletDebited",
            "WALLET_CREDITED, WalletCredited",
            "WALLET_TRANSFER_SETTLED, WalletTransferSettled",
            "WALLET_TRANSFER_NOT_SETTLED, WalletTransferNotSettled",
            "DEPOSIT_WALLET_VALIDATED, DepositWalletValidated",
            "DEPOSIT_WALLET_REJECTED, DepositWalletRejected",
            "FUNDS_RESERVED, FundsReserved",
            "FUNDS_RESERVATION_FAILED, FundsReservationFailed",
            "FUNDS_CAPTURED, FundsCaptured",
            "FUNDS_RELEASED, FundsReleased"})
    void eventTypesKeepTheNamesOtherServicesConsume(WalletEventType eventType, String wireName) {
        assertThat(eventType.getEventType()).isEqualTo(wireName);
    }
}
