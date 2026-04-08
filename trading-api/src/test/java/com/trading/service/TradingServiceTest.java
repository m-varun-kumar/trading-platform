package com.trading.service;

import com.trading.model.Order;
import com.trading.repository.OrderRepository;
import com.trading.repository.TradeRepository;
import com.trading.repository.TradingEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import org.springframework.kafka.core.KafkaTemplate;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("TradingService Unit Tests")
class TradingServiceTest {

    @Mock private OrderRepository orderRepository;
    @Mock private TradeRepository tradeRepository;
    @Mock private TradingEventRepository eventRepository;
    @Mock private ReactiveRedisTemplate<String, Object> redisTemplate;
    @Mock private ReactiveValueOperations<String, Object> valueOps;
    @Mock private KafkaTemplate<String, Object> kafkaTemplate;
    @Mock private OrderMatchingEngineService matchingEngineService;

    @InjectMocks
    private TradingService tradingService;

    private Order sampleOrder;

    @BeforeEach
    void setUp() {
        sampleOrder = Order.builder()
                .userId("user123")
                .symbol("RELIANCE")
                .orderType(Order.OrderType.LIMIT)
                .orderSide(Order.OrderSide.BUY)
                .quantity(new BigDecimal("10"))
                .price(new BigDecimal("2450.00"))
                .build();
    }

    @Test
    @DisplayName("Should place a valid limit order successfully")
    void testPlaceOrderSuccess() {
        Order savedOrder = Order.builder()
                .id("order-001")
                .userId("user123")
                .symbol("RELIANCE")
                .orderType(Order.OrderType.LIMIT)
                .orderSide(Order.OrderSide.BUY)
                .quantity(new BigDecimal("10"))
                .price(new BigDecimal("2450.00"))
                .status(Order.OrderStatus.PENDING)
                .filledQuantity(BigDecimal.ZERO)
                .build();

        com.trading.event.TradingEvent savedEvent = com.trading.event.TradingEvent.builder()
                .id("event-001")
                .eventType("ORDER_PLACED")
                .build();

        when(orderRepository.save(any(Order.class))).thenReturn(Mono.just(savedOrder));
        when(eventRepository.save(any())).thenReturn(Mono.just(savedEvent));

        StepVerifier.create(tradingService.placeOrder(sampleOrder))
                .expectNextMatches(order ->
                        order.getId() != null &&
                        order.getStatus() == Order.OrderStatus.PENDING &&
                        order.getSymbol().equals("RELIANCE"))
                .verifyComplete();

        verify(orderRepository, times(1)).save(any(Order.class));
    }

    @Test
    @DisplayName("Should reject limit order without price")
    void testPlaceOrderWithoutPriceFails() {
        sampleOrder.setPrice(null);

        StepVerifier.create(tradingService.placeOrder(sampleOrder))
                .expectError(IllegalArgumentException.class)
                .verify();

        verifyNoInteractions(orderRepository);
    }

    @Test
    @DisplayName("Should reject order with zero quantity")
    void testPlaceOrderZeroQuantityFails() {
        sampleOrder.setQuantity(BigDecimal.ZERO);

        StepVerifier.create(tradingService.placeOrder(sampleOrder))
                .expectError(IllegalArgumentException.class)
                .verify();
    }

    @Test
    @DisplayName("Should cancel a pending order")
    void testCancelOrderSuccess() {
        Order pendingOrder = Order.builder()
                .id("order-001")
                .userId("user123")
                .status(Order.OrderStatus.PENDING)
                .build();

        Order cancelledOrder = Order.builder()
                .id("order-001")
                .userId("user123")
                .status(Order.OrderStatus.CANCELLED)
                .build();

        com.trading.event.TradingEvent savedEvent = com.trading.event.TradingEvent.builder()
                .id("event-002")
                .eventType("ORDER_CANCELLED")
                .build();

        when(orderRepository.findById("order-001")).thenReturn(Mono.just(pendingOrder));
        when(orderRepository.save(any(Order.class))).thenReturn(Mono.just(cancelledOrder));
        when(eventRepository.save(any())).thenReturn(Mono.just(savedEvent));

        StepVerifier.create(tradingService.cancelOrder("order-001", "user123"))
                .expectNextMatches(order -> order.getStatus() == Order.OrderStatus.CANCELLED)
                .verifyComplete();
    }

    @Test
    @DisplayName("Should reject cancellation for wrong user")
    void testCancelOrderWrongUserFails() {
        Order pendingOrder = Order.builder()
                .id("order-001")
                .userId("user123")
                .status(Order.OrderStatus.PENDING)
                .build();

        when(orderRepository.findById("order-001")).thenReturn(Mono.just(pendingOrder));

        StepVerifier.create(tradingService.cancelOrder("order-001", "wrongUser"))
                .expectError(RuntimeException.class)
                .verify();
    }

    @Test
    @DisplayName("Should reject cancellation of filled order")
    void testCancelFilledOrderFails() {
        Order filledOrder = Order.builder()
                .id("order-001")
                .userId("user123")
                .status(Order.OrderStatus.FILLED)
                .build();

        when(orderRepository.findById("order-001")).thenReturn(Mono.just(filledOrder));

        StepVerifier.create(tradingService.cancelOrder("order-001", "user123"))
                .expectError(RuntimeException.class)
                .verify();
    }
}
