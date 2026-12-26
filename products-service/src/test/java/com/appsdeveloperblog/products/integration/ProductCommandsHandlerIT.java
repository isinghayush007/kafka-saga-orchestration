package com.appsdeveloperblog.products.integration;

import com.appsdeveloperblog.products.dao.jpa.entity.ProductEntity;
import com.appsdeveloperblog.products.dao.jpa.repository.ProductRepository;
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
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
class ProductCommandsHandlerIT {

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

    @Autowired
    private ProductRepository productRepository;

    @Value("${products.commands.topic.name}")
    private String productsCommandsTopic;

    @Value("${products.events.topic.name}")
    private String productsEventsTopic;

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

    private ProductEntity seedProduct(int quantity) {
        ProductEntity entity = new ProductEntity();
        entity.setId(UUID.randomUUID());
        entity.setName("Wireless Mouse");
        entity.setPrice(new BigDecimal("29.99"));
        entity.setQuantity(quantity);
        return productRepository.save(entity).block();
    }

    private JsonNode awaitEventForOrder(String topic, UUID orderId) {
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(java.util.List.of(topic));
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
        throw new AssertionError("No event for orderId " + orderId + " observed on topic " + topic + " within timeout");
    }

    @Test
    void reservingAvailableStock_decrementsInventoryAndPublishesProductReservedEvent() {
        ProductEntity product = seedProduct(100);
        UUID orderId = UUID.randomUUID();

        testCommandProducer.send(productsCommandsTopic,
                new com.appsdeveloperblog.core.dto.commands.ReserveProductCommand(orderId, product.getId(), 5));

        JsonNode event = awaitEventForOrder(productsEventsTopic, orderId);
        assertThat(event.get("productId").asText()).isEqualTo(product.getId().toString());
        assertThat(event.get("productQuantity").asInt()).isEqualTo(5);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                StepVerifier.create(productRepository.findById(product.getId()))
                        .assertNext(updated -> assertThat(updated.getQuantity()).isEqualTo(95))
                        .verifyComplete());
    }

    @Test
    void reservingMoreThanAvailableStock_leavesInventoryUnchangedAndPublishesFailedEvent() {
        ProductEntity product = seedProduct(2);
        UUID orderId = UUID.randomUUID();

        testCommandProducer.send(productsCommandsTopic,
                new com.appsdeveloperblog.core.dto.commands.ReserveProductCommand(orderId, product.getId(), 9999));

        JsonNode event = awaitEventForOrder(productsEventsTopic, orderId);
        assertThat(event.get("productId").asText()).isEqualTo(product.getId().toString());
        assertThat(event.get("productQuantity").asInt()).isEqualTo(9999);
        assertThat(event.has("productPrice")).isFalse();

        StepVerifier.create(productRepository.findById(product.getId()))
                .assertNext(unchanged -> assertThat(unchanged.getQuantity()).isEqualTo(2))
                .verifyComplete();
    }
}