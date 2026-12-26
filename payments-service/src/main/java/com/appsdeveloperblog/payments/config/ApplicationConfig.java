package com.appsdeveloperblog.payments.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;

@Configuration
public class ApplicationConfig {

    @Bean
    public RestTemplate ccpRestTemplate(
            RestTemplateBuilder restTemplateBuilder,
            @Value("${remote.ccp.connect-timeout:2000}") Duration connectTimeout,
            @Value("${remote.ccp.read-timeout:5000}") Duration readTimeout
    ) {
        return restTemplateBuilder
                .setConnectTimeout(connectTimeout)
                .setReadTimeout(readTimeout)
                .build();
    }
}
