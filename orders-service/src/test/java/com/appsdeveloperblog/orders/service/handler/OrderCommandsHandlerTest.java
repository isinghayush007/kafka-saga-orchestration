package com.appsdeveloperblog.orders.service.handler;

import com.appsdeveloperblog.core.dto.commands.ApproveOrderCommand;
import com.appsdeveloperblog.core.dto.events.OrderApprovedEvent;
import com.appsdeveloperblog.core.dto.events.RejectOrderCommand;
import com.appsdeveloperblog.orders.service.OrderService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import reactor.core.publisher.Mono;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderCommandsHandlerTest {

    private static final String ORDERS_EVENTS_TOPIC = "orders-events";

    @Mock
    private OrderService orderService;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private OrderCommandsHandler handler;

    @BeforeEach
    void setUp() {
        handler = new OrderCommandsHandler(orderService, kafkaTemplate, ORDERS_EVENTS_TOPIC);
    }

    @Test
    void approveOrder_publishesOrderApprovedEvent() {
        UUID orderId = UUID.randomUUID();
        when(orderService.approveOrder(orderId)).thenReturn(Mono.empty());

        handler.handleCommand(new ApproveOrderCommand(orderId));

        ArgumentCaptor<OrderApprovedEvent> eventCaptor = ArgumentCaptor.forClass(OrderApprovedEvent.class);
        verify(kafkaTemplate).send(eq(ORDERS_EVENTS_TOPIC), eq(orderId.toString()), eventCaptor.capture());
        assertThat(eventCaptor.getValue().getOrderId()).isEqualTo(orderId);
    }

    @Test
    void rejectOrder_doesNotPublishEvent() {
        UUID orderId = UUID.randomUUID();
        when(orderService.rejectOrder(orderId)).thenReturn(Mono.empty());

        handler.handleCommand(new RejectOrderCommand(orderId));

        verifyNoInteractions(kafkaTemplate);
    }
}
