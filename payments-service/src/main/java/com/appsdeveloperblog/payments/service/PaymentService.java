package com.appsdeveloperblog.payments.service;

import com.appsdeveloperblog.core.dto.Payment;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface PaymentService {
    Flux<Payment> findAll();

    Mono<Payment> process(Payment payment);
}
