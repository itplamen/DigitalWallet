package com.itplamen.digitalwallet.wallet.event;

import java.util.UUID;

public record WalletTransferOutcomeEvent(UUID transferId, String status, String reason) { }
