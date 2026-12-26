package com.appsdeveloperblog.payments.service;

import com.appsdeveloperblog.core.dto.Payment;
import com.appsdeveloperblog.core.exceptions.CreditCardProcessorUnavailableException;
import com.appsdeveloperblog.payments.dao.jpa.entity.PaymentEntity;
import com.appsdeveloperblog.payments.dao.jpa.repository.PaymentRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentServiceImplTest {

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private CreditCardProcessorRemoteService ccpRemoteService;

    private PaymentServiceImpl paymentService;

    @BeforeEach
    void setUp() {
        paymentService = new PaymentServiceImpl(paymentRepository, ccpRemoteService);
    }

    @Test
    void process_chargesTotalPriceAndPersistsPaymentWithGeneratedId() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        Payment payment = new Payment(orderId, productId, new BigDecimal("29.99"), 3);
        when(paymentRepository.findByOrderId(orderId)).thenReturn(Mono.empty());
        when(ccpRemoteService.process(any(BigInteger.class), any(BigDecimal.class))).thenReturn(Mono.empty());
        when(paymentRepository.save(any(PaymentEntity.class)))
                .thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));

        StepVerifier.create(paymentService.process(payment))
                .assertNext(processed -> {
                    assertThat(processed.getId()).isNotNull();
                    assertThat(processed.getOrderId()).isEqualTo(orderId);
                    assertThat(processed.getProductId()).isEqualTo(productId);
                    assertThat(processed.getProductPrice()).isEqualByComparingTo(new BigDecimal("29.99"));
                    assertThat(processed.getProductQuantity()).isEqualTo(3);
                })
                .verifyComplete();

        ArgumentCaptor<PaymentEntity> savedPaymentCaptor = ArgumentCaptor.forClass(PaymentEntity.class);
        verify(paymentRepository).save(savedPaymentCaptor.capture());
        PaymentEntity savedPayment = savedPaymentCaptor.getValue();
        assertThat(savedPayment.getId()).isNotNull();
        assertThat(savedPayment.getOrderId()).isEqualTo(orderId);
        assertThat(savedPayment.getProductId()).isEqualTo(productId);
        assertThat(savedPayment.getProductPrice()).isEqualByComparingTo(new BigDecimal("29.99"));
        assertThat(savedPayment.getProductQuantity()).isEqualTo(3);

        ArgumentCaptor<BigDecimal> amountCaptor = ArgumentCaptor.forClass(BigDecimal.class);
        verify(ccpRemoteService).process(eq(new BigInteger(PaymentServiceImpl.SAMPLE_CREDIT_CARD_NUMBER)), amountCaptor.capture());
        assertThat(amountCaptor.getValue()).isEqualByComparingTo(new BigDecimal("89.97"));
    }

    @Test
    void process_propagatesExceptionAndNeverPersists_whenCardProcessorIsUnavailable() {
        UUID orderId = UUID.randomUUID();
        Payment payment = new Payment(orderId, UUID.randomUUID(), new BigDecimal("10.00"), 1);
        when(paymentRepository.findByOrderId(orderId)).thenReturn(Mono.empty());
        when(ccpRemoteService.process(any(BigInteger.class), any(BigDecimal.class)))
                .thenReturn(Mono.error(new CreditCardProcessorUnavailableException(new RuntimeException("down"))));

        StepVerifier.create(paymentService.process(payment))
                .expectError(CreditCardProcessorUnavailableException.class)
                .verify();

        verify(paymentRepository, never()).save(any());
    }

    @Test
    void process_returnsExistingPaymentWithoutCharging_whenOrderWasAlreadyPaid() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        PaymentEntity existing = new PaymentEntity();
        existing.setId(paymentId);
        existing.setOrderId(orderId);
        existing.setProductId(productId);
        existing.setProductPrice(new BigDecimal("29.99"));
        existing.setProductQuantity(3);
        when(paymentRepository.findByOrderId(orderId)).thenReturn(Mono.just(existing));

        StepVerifier.create(paymentService.process(new Payment(orderId, productId, new BigDecimal("29.99"), 3)))
                .assertNext(payment -> {
                    assertThat(payment.getId()).isEqualTo(paymentId);
                    assertThat(payment.getOrderId()).isEqualTo(orderId);
                    assertThat(payment.getProductId()).isEqualTo(productId);
                })
                .verifyComplete();

        verifyNoInteractions(ccpRemoteService);
        verify(paymentRepository, never()).save(any());
    }
}