package com.itplamen.digitalwallet.paymentservice.service;

import com.itplamen.digitalwallet.paymentservice.dto.DepositResponse;
import com.itplamen.digitalwallet.paymentservice.dto.PaymentRequest;
import com.itplamen.digitalwallet.paymentservice.dto.WithdrawalResponse;
import com.itplamen.digitalwallet.paymentservice.entity.Payment;
import com.itplamen.digitalwallet.paymentservice.entity.PaymentType;
import com.itplamen.digitalwallet.paymentservice.mapper.PaymentMapper;
import com.itplamen.digitalwallet.paymentservice.repository.PaymentRepository;
import com.itplamen.digitalwallet.platform.idempotency.service.IdempotentExecutor;
import com.itplamen.digitalwallet.platform.currency.CurrencyCodes;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentOperation;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentOutcome;
import com.itplamen.digitalwallet.platform.idempotency.dto.IdempotentResult;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.function.Function;

@Service
@RequiredArgsConstructor
public class PaymentService {

    private static final int CREATED_RESPONSE_STATUS = 201;

    private final IdempotentExecutor idempotentExecutor;
    private final PaymentRepository paymentRepository;
    private final PaymentMapper paymentMapper;
    private final PaymentEventOutboxService paymentEventOutboxService;

    public Mono<IdempotentResult<WithdrawalResponse>> createWithdrawal(String idempotencyKey, PaymentRequest request) {
        return createPayment(
                idempotencyKey,
                PaymentType.WITHDRAWAL,
                request,
                WithdrawalResponse.class,
                payment -> new WithdrawalResponse(payment.getId(), payment.getStatus()),
                paymentEventOutboxService::saveWithdrawalRequested);
    }

    public Mono<IdempotentResult<DepositResponse>> createDeposit(String idempotencyKey, PaymentRequest request) {
        return createPayment(
                idempotencyKey,
                PaymentType.DEPOSIT,
                request,
                DepositResponse.class,
                payment -> new DepositResponse(payment.getId(), payment.getStatus()),
                paymentEventOutboxService::saveDepositRequested);
    }

    private <R> Mono<IdempotentResult<R>> createPayment(
            String idempotencyKey,
            PaymentType type,
            PaymentRequest request,
            Class<R> responseType,
            Function<Payment, R> responseFactory,
            Function<Payment, Mono<Void>> outboxWriter) {
        PaymentRequest normalizedRequest = normalize(request);
        return idempotentExecutor.execute(idempotencyKey, new IdempotentOperation<>(
                normalizedRequest,
                CREATED_RESPONSE_STATUS,
                responseType,
                () -> paymentRepository.save(paymentMapper.toEntity(normalizedRequest, type))
                        .flatMap(payment -> outboxWriter.apply(payment)
                                .thenReturn(new IdempotentOutcome<>(payment.getId(), responseFactory.apply(payment))))));
    }

    private PaymentRequest normalize(PaymentRequest request) {
        return new PaymentRequest(
                request.accountId(),
                request.amount().stripTrailingZeros(),
                CurrencyCodes.normalize(request.currency()));
    }
}
