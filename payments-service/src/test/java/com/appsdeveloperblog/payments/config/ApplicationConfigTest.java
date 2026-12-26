package com.appsdeveloperblog.payments.config;

import com.appsdeveloperblog.core.exceptions.CreditCardProcessorUnavailableException;
import com.appsdeveloperblog.payments.service.CreditCardProcessorRemoteServiceImpl;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class ApplicationConfigTest {

    @Test
    void ccpWebClient_timesOut_whenProcessorDoesNotRespondInTime() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/ccp/process", exchange -> {
            try {
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            WebClient webClient = new ApplicationConfig().ccpWebClient(
                    WebClient.builder(),
                    "http://127.0.0.1:" + server.getAddress().getPort(),
                    Duration.ofMillis(250),
                    Duration.ofMillis(250)
            );
            var service = new CreditCardProcessorRemoteServiceImpl(webClient);

            StepVerifier.create(service.process(new BigInteger("123456789"), new BigDecimal("10.00")))
                    .expectErrorSatisfies(error -> {
                        assertThat(error).isInstanceOf(CreditCardProcessorUnavailableException.class);
                        assertThat(error.getCause()).isInstanceOf(WebClientRequestException.class);
                    })
                    .verify();
        } finally {
            server.stop(0);
        }
    }
}
