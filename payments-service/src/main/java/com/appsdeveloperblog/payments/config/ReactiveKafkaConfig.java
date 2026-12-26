package com.appsdeveloperblog.payments.config;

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
                ? "payments-tx-"
                : kafkaProperties.getProducer().getTransactionIdPrefix();
        // ponytail: one stable id suits the single-instance demo; derive it per partition when scaling out.
        producerProperties.put(
                ProducerConfig.TRANSACTIONAL_ID_CONFIG,
                prefix + "payments-reactive"
        );
        return new ReactiveKafkaProducerTemplate<>(SenderOptions.create(producerProperties));
    }

    @Bean
    ReactiveKafkaConsumerTemplate<String, Object> reactiveKafkaConsumerTemplate(
            KafkaProperties kafkaProperties,
            @Value("${payments.commands.topic.name}") String paymentsCommandsTopic
    ) {
        ReceiverOptions<String, Object> receiverOptions = ReceiverOptions
                .<String, Object>create(kafkaProperties.buildConsumerProperties())
                .subscription(List.of(paymentsCommandsTopic));
        return new ReactiveKafkaConsumerTemplate<>(receiverOptions);
    }
}