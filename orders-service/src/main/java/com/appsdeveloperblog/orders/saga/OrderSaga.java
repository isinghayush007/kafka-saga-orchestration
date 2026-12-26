package com.appsdeveloperblog.orders.saga;

import com.appsdeveloperblog.core.dto.commands.ApproveOrderCommand;
import com.appsdeveloperblog.core.dto.commands.ProcessPaymentCommand;
import com.appsdeveloperblog.core.dto.commands.ReserveProductCommand;
import com.appsdeveloperblog.core.dto.events.*;
import com.appsdeveloperblog.core.types.OrderStatus;
import com.appsdeveloperblog.orders.service.OrderHistoryService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@KafkaListener(topics = {
        "${orders.events.topic.name}",
        "${products.event.topic.name}",
        "${payments.events.topic.name}"
})
public class OrderSaga {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String productsCommandsTopicName;
    private final String paymentsCommandsTopicName;
    private final String ordersCommandsTopicName;
    private final OrderHistoryService orderHistoryService;

    public OrderSaga(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${products.commands.topic.name}") String productsCommandsTopicName,
            @Value("${payments.commands.topic.name}") String paymentsCommandsTopicName,
            @Value("${orders.commands.topic.name}") String ordersCommandsTopicName,
            OrderHistoryService orderHistoryService
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.productsCommandsTopicName = productsCommandsTopicName;
        this.paymentsCommandsTopicName = paymentsCommandsTopicName;
        this.ordersCommandsTopicName = ordersCommandsTopicName;
        this.orderHistoryService = orderHistoryService;
    }

    @KafkaHandler
    public void handleEvent(@Payload OrderCreatedEvent event) {
        ReserveProductCommand command = new ReserveProductCommand(
                event.getOrderId(),
                event.getProductId(),
                event.getProductQuantity()
        );

        kafkaTemplate.send(productsCommandsTopicName, event.getOrderId().toString(), command);

        orderHistoryService.add(event.getOrderId(), OrderStatus.CREATED).block();
    }

    @KafkaHandler
    public void handleEvent(@Payload ProductReservedEvent event) {
        ProcessPaymentCommand command = new ProcessPaymentCommand(
                event.getOrderId(),
                event.getProductId(),
                event.getProductPrice(),
                event.getProductQuantity()
        );

        kafkaTemplate.send(paymentsCommandsTopicName, event.getOrderId().toString(), command);
    }

    @KafkaHandler
    public void handleEvent(@Payload PaymentProcessedEvent event) {
        ApproveOrderCommand approveOrderCommand = new ApproveOrderCommand(event.getOrderId());

        kafkaTemplate.send(ordersCommandsTopicName, event.getOrderId().toString(), approveOrderCommand);
    }

    @KafkaHandler
    public void handleEvent(@Payload OrderApprovedEvent orderApprovedEvent) {
        orderHistoryService.add(orderApprovedEvent.getOrderId(), OrderStatus.APPROVED).block();
    }

    @KafkaHandler
    public void handleEvent(@Payload PaymentFailedEvent paymentFailedEvent) {
        CancelProductReservationCommand cancelProductReservationCommand = new CancelProductReservationCommand(
                paymentFailedEvent.getproductId(),
                paymentFailedEvent.getOrderId(),
                paymentFailedEvent.getProductQuantity()
        );

        kafkaTemplate.send(productsCommandsTopicName, paymentFailedEvent.getOrderId().toString(), cancelProductReservationCommand);
    }

    @KafkaHandler
    public void handleEvent(@Payload ProductReservationCancelledEvent productReservationCancelledEvent) {
        RejectOrderCommand rejectOrderCommand = new RejectOrderCommand(productReservationCancelledEvent.getOrderId());
        kafkaTemplate.send(ordersCommandsTopicName, productReservationCancelledEvent.getOrderId().toString(), rejectOrderCommand);
        orderHistoryService.add(productReservationCancelledEvent.getOrderId(), OrderStatus.REJECTED).block();
    }

    @KafkaHandler
    public void handleEvent(@Payload ProductReservationFailedEvent productReservationFailedEvent) {
        RejectOrderCommand rejectOrderCommand = new RejectOrderCommand(productReservationFailedEvent.getOrderId());
        kafkaTemplate.send(ordersCommandsTopicName, productReservationFailedEvent.getOrderId().toString(), rejectOrderCommand);
        orderHistoryService.add(productReservationFailedEvent.getOrderId(), OrderStatus.REJECTED).block();
    }
}
