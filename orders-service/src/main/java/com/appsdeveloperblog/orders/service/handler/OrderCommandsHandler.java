package com.appsdeveloperblog.orders.service.handler;

import com.appsdeveloperblog.core.dto.commands.ApproveOrderCommand;
import com.appsdeveloperblog.core.dto.events.OrderApprovedEvent;
import com.appsdeveloperblog.core.dto.events.RejectOrderCommand;
import com.appsdeveloperblog.orders.service.OrderService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@KafkaListener(topics = "${orders.commands.topic.name}")
public class OrderCommandsHandler {

    private final OrderService orderService;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String ordersEventsTopicName;

    public OrderCommandsHandler(
            OrderService orderService,
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${orders.events.topic.name}") String ordersEventsTopicName
    ) {
        this.orderService = orderService;
        this.kafkaTemplate = kafkaTemplate;
        this.ordersEventsTopicName = ordersEventsTopicName;
    }

    @KafkaHandler
    public void handleCommand(@Payload ApproveOrderCommand command) {
        // ponytail: Kafka listener is still imperative; a reactive consumer will remove this bridge.
        orderService.approveOrder(command.getOrderId()).block();
        OrderApprovedEvent event = new OrderApprovedEvent(command.getOrderId());
        kafkaTemplate.send(ordersEventsTopicName, command.getOrderId().toString(), event);
    }

    @KafkaHandler
    public void handleCommand(@Payload RejectOrderCommand command) {
        // ponytail: Kafka listener is still imperative; a reactive consumer will remove this bridge.
        orderService.rejectOrder(command.getOrderId()).block();
    }
}