package com.appsdeveloperblog.products.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.reactive.ReactiveKafkaConsumerTemplate;
import org.springframework.kafka.core.reactive.ReactiveKafkaProducerTemplate;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.sender.SenderOptions;

import java.util.List;

@Configuration
public class ReactiveKafkaConfig {

    @Bean
    ReactiveKafkaProducerTemplate<String, Object> reactiveKafkaProducerTemplate(KafkaProperties kafkaProperties) {
        var producerProperties = kafkaProperties.buildProducerProperties();
        String prefix = kafkaProperties.getProducer().getTransactionIdPrefix() == null
                ? "products-tx-"
                : kafkaProperties.getProducer().getTransactionIdPrefix();
        // ponytail: stable transactional id for a single instance; add a per-instance suffix when scaling out.
        producerProperties.put(
                ProducerConfig.TRANSACTIONAL_ID_CONFIG,
                prefix + "products-reactive"
        );
        return new ReactiveKafkaProducerTemplate<>(SenderOptions.create(producerProperties));
    }

    @Bean
    ReactiveKafkaConsumerTemplate<String, Object> reactiveKafkaConsumerTemplate(
            KafkaProperties kafkaProperties,
            @Value("${products.commands.topic.name}") String productsCommandsTopic
    ) {
        ReceiverOptions<String, Object> receiverOptions = ReceiverOptions
                .<String, Object>create(kafkaProperties.buildConsumerProperties())
                .subscription(List.of(productsCommandsTopic));
        return new ReactiveKafkaConsumerTemplate<>(receiverOptions);
    }
}