package com.appsdeveloperblog.payments.service;

import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.BigInteger;

public interface CreditCardProcessorRemoteService {
    Mono<Void> process(BigInteger cardNumber, BigDecimal paymentAmount);
}
