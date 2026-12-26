package com.appsdeveloperblog.payments.service;

import com.appsdeveloperblog.core.dto.CreditCardProcessRequest;
import com.appsdeveloperblog.core.exceptions.CreditCardProcessorUnavailableException;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.BigInteger;

@Service
public class CreditCardProcessorRemoteServiceImpl implements CreditCardProcessorRemoteService {
    private final WebClient ccpWebClient;

    public CreditCardProcessorRemoteServiceImpl(WebClient ccpWebClient) {
        this.ccpWebClient = ccpWebClient;
    }

    @Override
    public Mono<Void> process(BigInteger cardNumber, BigDecimal paymentAmount) {
        var request = new CreditCardProcessRequest(cardNumber, paymentAmount);

        return ccpWebClient.post()
                .uri("/ccp/process")
                .bodyValue(request)
                .retrieve()
                .toBodilessEntity()
                .then()
                .onErrorResume(WebClientResponseException.class, response ->
                        response.getStatusCode().is5xxServerError() || response.getStatusCode().value() == 429
                                ? Mono.error(new CreditCardProcessorUnavailableException(response))
                                : Mono.error(response))
                .onErrorMap(WebClientRequestException.class, CreditCardProcessorUnavailableException::new);
    }
}
