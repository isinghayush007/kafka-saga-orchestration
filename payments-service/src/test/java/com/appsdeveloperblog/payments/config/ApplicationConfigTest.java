package com.appsdeveloperblog.payments.config;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ApplicationConfigTest {

    @Test
    void ccpRestTemplate_timesOut_whenProcessorDoesNotRespondInTime() throws IOException {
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
            RestTemplate restTemplate = new ApplicationConfig().ccpRestTemplate(
                    new RestTemplateBuilder(),
                    Duration.ofMillis(250),
                    Duration.ofMillis(250)
            );
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/ccp/process";

            assertThatThrownBy(() -> restTemplate.postForObject(url, "{}", String.class))
                    .isInstanceOf(ResourceAccessException.class)
                    .hasRootCauseInstanceOf(SocketTimeoutException.class);
        } finally {
            server.stop(0);
        }
    }
}
