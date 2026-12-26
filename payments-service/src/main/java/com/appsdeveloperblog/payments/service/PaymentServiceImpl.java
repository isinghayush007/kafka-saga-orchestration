package com.appsdeveloperblog.payments.service;

import com.appsdeveloperblog.core.dto.Payment;
import com.appsdeveloperblog.payments.dao.jpa.entity.PaymentEntity;
import com.appsdeveloperblog.payments.dao.jpa.repository.PaymentRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.UUID;

@Service
public class PaymentServiceImpl implements PaymentService {
    public static final String SAMPLE_CREDIT_CARD_NUMBER = "374245455400126";
    private final PaymentRepository paymentRepository;
    private final CreditCardProcessorRemoteService ccpRemoteService;

    public PaymentServiceImpl(PaymentRepository paymentRepository,
                              CreditCardProcessorRemoteService ccpRemoteService) {
        this.paymentRepository = paymentRepository;
        this.ccpRemoteService = ccpRemoteService;
    }

    @Override
    public Mono<Payment> process(Payment payment) {
        return paymentRepository.findByOrderId(payment.getOrderId())
                .map(this::toPayment)
                .switchIfEmpty(Mono.defer(() -> chargeAndPersist(payment)));
    }

    private Mono<Payment> chargeAndPersist(Payment payment) {
        BigDecimal totalPrice = payment.getProductPrice()
                .multiply(new BigDecimal(payment.getProductQuantity()));

        return ccpRemoteService.process(new BigInteger(SAMPLE_CREDIT_CARD_NUMBER), totalPrice)
                .then(Mono.defer(() -> {
                    PaymentEntity paymentEntity = new PaymentEntity();
                    paymentEntity.setId(UUID.randomUUID());
                    paymentEntity.setOrderId(payment.getOrderId());
                    paymentEntity.setProductId(payment.getProductId());
                    paymentEntity.setProductPrice(payment.getProductPrice());
                    paymentEntity.setProductQuantity(payment.getProductQuantity());
                    return paymentRepository.save(paymentEntity);
                }))
                .map(this::toPayment);
    }

    @Override
    public Flux<Payment> findAll() {
        return paymentRepository.findAll().map(this::toPayment);
    }

    private Payment toPayment(PaymentEntity entity) {
        return new Payment(
                entity.getId(),
                entity.getOrderId(),
                entity.getProductId(),
                entity.getProductPrice(),
                entity.getProductQuantity()
        );
    }
}