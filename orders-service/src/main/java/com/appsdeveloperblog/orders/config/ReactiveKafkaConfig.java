package com.appsdeveloperblog.orders.config;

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
    ReactiveKafkaProducerTemplate<String, Object> ordersConsumerProducerTemplate(KafkaProperties kafkaProperties) {
        var producerProperties = kafkaProperties.buildProducerProperties();
        String prefix = kafkaProperties.getProducer().getTransactionIdPrefix() == null
                ? "orders-tx-"
                : kafkaProperties.getProducer().getTransactionIdPrefix();
        // ponytail: one stable id suits the single-instance demo; derive it per instance when scaling out.
        producerProperties.put(
                ProducerConfig.TRANSACTIONAL_ID_CONFIG,
                prefix + "orders-reactive"
        );
        return new ReactiveKafkaProducerTemplate<>(SenderOptions.create(producerProperties));
    }

    @Bean
    ReactiveKafkaProducerTemplate<String, Object> ordersHttpProducerTemplate(KafkaProperties kafkaProperties) {
        var producerProperties = kafkaProperties.buildProducerProperties();
        producerProperties.remove(ProducerConfig.TRANSACTIONAL_ID_CONFIG);
        return new ReactiveKafkaProducerTemplate<>(SenderOptions.create(producerProperties));
    }

    @Bean
    ReactiveKafkaConsumerTemplate<String, Object> reactiveKafkaConsumerTemplate(
            KafkaProperties kafkaProperties,
            @Value("${orders.events.topic.name}") String ordersEventsTopic,
            @Value("${products.event.topic.name}") String productsEventsTopic,
            @Value("${payments.events.topic.name}") String paymentsEventsTopic,
            @Value("${orders.commands.topic.name}") String ordersCommandsTopic
    ) {
        ReceiverOptions<String, Object> receiverOptions = ReceiverOptions
                .<String, Object>create(kafkaProperties.buildConsumerProperties())
                .subscription(List.of(
                        ordersEventsTopic,
                        productsEventsTopic,
                        paymentsEventsTopic,
                        ordersCommandsTopic
                ));
        return new ReactiveKafkaConsumerTemplate<>(receiverOptions);
    }
}