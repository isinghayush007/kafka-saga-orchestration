package com.appsdeveloperblog.orders.integration;

import com.appsdeveloperblog.core.dto.Order;
import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.dao.jpa.repository.OrderRepository;
import com.appsdeveloperblog.orders.service.OrderHistoryService;
import com.appsdeveloperblog.orders.service.OrderService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
class OrderServiceImplIT {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
            .withKraft();

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        // Topics are auto-created lazily on first access; read from the beginning so the
        // saga listener never misses an event produced before it finishes joining the group.
        registry.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
    }

    @Autowired
    private OrderService orderService;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OrderHistoryService orderHistoryService;

    @Value("${orders.events.topic.name}")
    private String ordersEventsTopic;

    @Value("${products.commands.topic.name}")
    private String productsCommandsTopic;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private JsonNode awaitJsonForOrder(String topic, UUID orderId) {
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(List.of(topic));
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
        throw new AssertionError("No message for orderId " + orderId + " observed on topic " + topic);
    }

    @Test
    void placeOrder_persistsCreatedOrder_publishesOrderCreatedEvent_andSagaEmitsReserveProductCommand() {
        UUID customerId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();

        Order placed = orderService.placeOrder(new Order(customerId, productId, 3, OrderStatus.CREATED)).block();

        assertThat(placed.getOrderId()).isNotNull();
        assertThat(placed.getStatus()).isEqualTo(OrderStatus.CREATED);
        UUID orderId = placed.getOrderId();

        // DB write happened
        StepVerifier.create(orderRepository.findById(orderId))
                .assertNext(entity -> assertThat(entity.getStatus()).isEqualTo(OrderStatus.CREATED))
                .verifyComplete();

        // OrderCreatedEvent was produced to orders-events
        JsonNode createdEvent = awaitJsonForOrder(ordersEventsTopic, orderId);
        assertThat(createdEvent.get("productId").asText()).isEqualTo(productId.toString());
        assertThat(createdEvent.get("customerId").asText()).isEqualTo(customerId.toString());
        assertThat(createdEvent.get("productQuantity").asInt()).isEqualTo(3);

        // OrdersKafkaConsumer consumed that event (read_committed) and produced a ReserveProductCommand
        JsonNode reserveCommand = awaitJsonForOrder(productsCommandsTopic, orderId);
        assertThat(reserveCommand.get("productId").asText()).isEqualTo(productId.toString());
        assertThat(reserveCommand.get("productQuantity").asInt()).isEqualTo(3);

        // OrdersKafkaConsumer recorded CREATED history
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                StepVerifier.create(orderHistoryService.findByOrderId(orderId))
                        .expectNextMatches(h -> h.getStatus() == OrderStatus.CREATED)
                        .verifyComplete());
    }

    @Test
    void placeOrder_concurrentlyPersistsAndPublishesBothOrders() {
        UUID customerId = UUID.randomUUID();
        UUID firstProductId = UUID.randomUUID();
        UUID secondProductId = UUID.randomUUID();

        List<Order> placed = Mono.zip(
                        orderService.placeOrder(new Order(customerId, firstProductId, 1, OrderStatus.CREATED)),
                        orderService.placeOrder(new Order(customerId, secondProductId, 2, OrderStatus.CREATED))
                )
                .map(tuple -> List.of(tuple.getT1(), tuple.getT2()))
                .block(Duration.ofSeconds(15));

        assertThat(placed).hasSize(2);
        Order first = placed.get(0);
        Order second = placed.get(1);
        assertThat(first.getOrderId()).isNotEqualTo(second.getOrderId());

        assertOrderFlow(first, customerId, firstProductId, 1);
        assertOrderFlow(second, customerId, secondProductId, 2);
    }

    private void assertOrderFlow(Order placed, UUID customerId, UUID productId, int quantity) {
        UUID orderId = placed.getOrderId();
        assertThat(orderId).isNotNull();
        assertThat(placed.getStatus()).isEqualTo(OrderStatus.CREATED);

        StepVerifier.create(orderRepository.findById(orderId))
                .assertNext(entity -> assertThat(entity.getStatus()).isEqualTo(OrderStatus.CREATED))
                .verifyComplete();

        JsonNode createdEvent = awaitJsonForOrder(ordersEventsTopic, orderId);
        assertThat(createdEvent.get("productId").asText()).isEqualTo(productId.toString());
        assertThat(createdEvent.get("customerId").asText()).isEqualTo(customerId.toString());
        assertThat(createdEvent.get("productQuantity").asInt()).isEqualTo(quantity);

        JsonNode reserveCommand = awaitJsonForOrder(productsCommandsTopic, orderId);
        assertThat(reserveCommand.get("productId").asText()).isEqualTo(productId.toString());
        assertThat(reserveCommand.get("productQuantity").asInt()).isEqualTo(quantity);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                StepVerifier.create(orderHistoryService.findByOrderId(orderId))
                        .expectNextMatches(h -> h.getStatus() == OrderStatus.CREATED)
                        .verifyComplete());
    }
}