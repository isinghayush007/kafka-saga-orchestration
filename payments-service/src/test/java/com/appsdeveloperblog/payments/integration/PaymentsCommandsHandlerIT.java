package com.appsdeveloperblog.payments.integration;

import com.appsdeveloperblog.core.dto.commands.ProcessPaymentCommand;
import com.appsdeveloperblog.core.exceptions.CreditCardProcessorUnavailableException;
import com.appsdeveloperblog.payments.dao.jpa.repository.PaymentRepository;
import com.appsdeveloperblog.payments.service.CreditCardProcessorRemoteService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

@SpringBootTest
@Testcontainers
class PaymentsCommandsHandlerIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
            .withKraft();

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        // Topics are auto-created lazily on first access; read from the beginning so the
        // listener never misses a command produced before it finishes joining the group.
        registry.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
    }

    @MockBean
    private CreditCardProcessorRemoteService ccpRemoteService;

    @Autowired
    private PaymentRepository paymentRepository;

    @Value("${payments.commands.topic.name}")
    private String paymentsCommandsTopic;

    @Value("${payments.events.topic.name}")
    private String paymentsEventsTopic;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private KafkaTemplate<String, Object> testCommandProducer;

    @BeforeEach
    void setUp() {
        Map<String, Object> producerProps = new HashMap<>();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        testCommandProducer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));
    }

    @AfterEach
    void tearDown() {
        testCommandProducer.destroy();
    }

    private JsonNode awaitEventForOrder(UUID orderId) {
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(List.of(paymentsEventsTopic));
            long deadline = System.currentTimeMillis() + Duration.ofSeconds(15).toMillis();
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode node = objectMapper.readTree(record.value());
                        if (node.has("orderId") && orderId.toString().equals(node.get("orderId").asText())) {
                            return node;
                        }
                    } catch (Exception ignored) {
                        // not JSON we care about
                    }
                }
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        throw new AssertionError("No event for orderId " + orderId + " observed on " + paymentsEventsTopic);
    }

    @Test
    void processingPayment_chargesCard_persistsPayment_andPublishesPaymentProcessedEvent() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        Mockito.when(ccpRemoteService.process(any(BigInteger.class), any(BigDecimal.class)))
                .thenReturn(Mono.empty());

        testCommandProducer.send(paymentsCommandsTopic,
                new ProcessPaymentCommand(orderId, productId, new BigDecimal("29.99"), 2));

        JsonNode event = awaitEventForOrder(orderId);
        assertThat(event.has("paymentId")).isTrue();
        assertThat(event.get("paymentId").asText()).isNotBlank();

        Mockito.verify(ccpRemoteService).process(any(BigInteger.class), any(BigDecimal.class));

        // The event must reference the already-committed row, not just any row for this order/product.
        UUID paymentId = UUID.fromString(event.get("paymentId").asText());
        StepVerifier.create(paymentRepository.findById(paymentId))
                .assertNext(saved -> {
                    assertThat(saved.getId()).isEqualTo(paymentId);
                    assertThat(saved.getOrderId()).isEqualTo(orderId);
                    assertThat(saved.getProductId()).isEqualTo(productId);
                    assertThat(saved.getProductPrice()).isEqualByComparingTo(new BigDecimal("29.99"));
                    assertThat(saved.getProductQuantity()).isEqualTo(2);
                })
                .verifyComplete();
    }

    @Test
    void processingPayment_publishesPaymentFailedEvent_whenCardProcessorIsUnavailable() {
        UUID orderId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        Mockito.when(ccpRemoteService.process(any(BigInteger.class), any(BigDecimal.class)))
                .thenReturn(Mono.error(new CreditCardProcessorUnavailableException(new RuntimeException("ccp down"))));

        testCommandProducer.send(paymentsCommandsTopic,
                new ProcessPaymentCommand(orderId, productId, new BigDecimal("29.99"), 2));

        JsonNode event = awaitEventForOrder(orderId);
        assertThat(event.get("productId").asText()).isEqualTo(productId.toString());
        assertThat(event.get("productQuantity").asInt()).isEqualTo(2);
        assertThat(event.has("paymentId")).isFalse();

        StepVerifier.create(paymentRepository.findAll().filter(p -> orderId.equals(p.getOrderId())))
                .verifyComplete();
    }
}