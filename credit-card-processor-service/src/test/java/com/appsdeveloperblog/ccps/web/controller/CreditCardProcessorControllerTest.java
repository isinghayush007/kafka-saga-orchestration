package com.appsdeveloperblog.ccps.web.controller;

import com.appsdeveloperblog.core.dto.CreditCardProcessRequest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.math.BigDecimal;
import java.math.BigInteger;

@WebFluxTest(CreditCardProcessorController.class)
class CreditCardProcessorControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @Test
    void processCreditCard_returnsAccepted_forValidRequest() {
        var request = new CreditCardProcessRequest(new BigInteger("123456789"), new BigDecimal("10.00"));

        webTestClient.post()
                .uri("/ccp/process")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isAccepted();
    }

    @Test
    void processCreditCard_returnsBadRequest_whenPaymentAmountIsMissing() {
        var request = new CreditCardProcessRequest(new BigInteger("123456789"), null);

        webTestClient.post()
                .uri("/ccp/process")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest();
    }
}
