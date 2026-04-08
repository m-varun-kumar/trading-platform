package com.trading.service;

import com.trading.event.TradingEvent;
import com.trading.model.Order;
import com.trading.model.Trade;
import com.trading.repository.OrderRepository;
import com.trading.repository.TradeRepository;
import com.trading.repository.TradingEventRepository;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class TradingService {

    private final OrderRepository orderRepository;
    private final TradeRepository tradeRepository;
    private final TradingEventRepository eventRepository;
    private final ReactiveRedisTemplate<String, Object> redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final OrderMatchingEngineService matchingEngineService;

    private static final String ORDER_TOPIC = "trading.orders";
    private static final String TRADE_TOPIC = "trading.trades";
    private static final Duration CACHE_TTL = Duration.ofSeconds(30);

    /**
     * Place a new order - main entry point for order creation
     */
    public Mono<Order> placeOrder(Order order) {
        return validateOrder(order)
                .flatMap(this::enrichOrder)
                .flatMap(orderRepository::save)
                .flatMap(savedOrder -> publishOrderEvent(savedOrder, "ORDER_PLACED").thenReturn(savedOrder))
                .flatMap(savedOrder -> {
                    // Send to matching engine asynchronously
                    kafkaTemplate.send(ORDER_TOPIC, savedOrder.getSymbol(), savedOrder);
                    return Mono.just(savedOrder);
                })
                .doOnSuccess(o -> log.info("Order placed: {} for {} {}", o.getId(), o.getOrderSide(), o.getSymbol()))
                .doOnError(e -> log.error("Failed to place order: {}", e.getMessage()));
    }

    /**
     * Cancel an existing order
     */
    public Mono<Order> cancelOrder(String orderId, String userId) {
        return orderRepository.findById(orderId)
                .switchIfEmpty(Mono.error(new RuntimeException("Order not found: " + orderId)))
                .flatMap(order -> {
                    if (!order.getUserId().equals(userId)) {
                        return Mono.error(new RuntimeException("Not authorized to cancel this order"));
                    }
                    if (!isCancellable(order.getStatus())) {
                        return Mono.error(new RuntimeException("Order cannot be cancelled: " + order.getStatus()));
                    }
                    order.setStatus(Order.OrderStatus.CANCELLED);
                    order.setUpdatedAt(Instant.now());
                    return orderRepository.save(order);
                })
                .flatMap(order -> publishOrderEvent(order, "ORDER_CANCELLED").thenReturn(order))
                .doOnSuccess(o -> log.info("Order cancelled: {}", o.getId()));
    }

    /**
     * Get orders for a user
     */
    public Flux<Order> getOrdersByUserId(String userId) {
        String cacheKey = "orders:user:" + userId;
        return redisTemplate.opsForValue().get(cacheKey)
                .cast(Flux.class)
                .switchIfEmpty(
                        orderRepository.findByUserId(userId)
                                .collectList()
                                .flatMap(orders -> redisTemplate.opsForValue()
                                        .set(cacheKey, orders, CACHE_TTL)
                                        .thenReturn(orders))
                                .flatMapMany(Flux::fromIterable)
                )
                .onErrorResume(e -> orderRepository.findByUserId(userId));
    }

    /**
     * Get order book for a symbol (open orders)
     */
    @CircuitBreaker(name = "tradingService", fallbackMethod = "getOrderBookFallback")
    public Flux<Order> getOrderBook(String symbol) {
        return orderRepository.findBySymbolAndStatusIn(
                symbol,
                java.util.List.of(Order.OrderStatus.OPEN, Order.OrderStatus.PARTIALLY_FILLED)
        );
    }

    public Flux<Order> getOrderBookFallback(String symbol, Exception e) {
        log.warn("Circuit breaker activated for getOrderBook: {}", e.getMessage());
        return Flux.empty();
    }

    /**
     * Get recent trades for a symbol
     */
    public Flux<Trade> getRecentTrades(String symbol) {
        Instant from = Instant.now().minus(Duration.ofHours(24));
        return tradeRepository.findBySymbolAndDateRange(symbol, from, Instant.now());
    }

    /**
     * Execute trade match - called by matching engine
     */
    public Mono<Trade> executeTrade(String buyOrderId, String sellOrderId,
                                    String symbol, BigDecimal quantity, BigDecimal price) {
        return Mono.zip(
                orderRepository.findById(buyOrderId),
                orderRepository.findById(sellOrderId)
        ).flatMap(tuple -> {
            Order buyOrder = tuple.getT1();
            Order sellOrder = tuple.getT2();

            Trade trade = Trade.builder()
                    .id(UUID.randomUUID().toString())
                    .buyOrderId(buyOrderId)
                    .sellOrderId(sellOrderId)
                    .buyUserId(buyOrder.getUserId())
                    .sellUserId(sellOrder.getUserId())
                    .symbol(symbol)
                    .quantity(quantity)
                    .price(price)
                    .totalValue(quantity.multiply(price))
                    .buyerFee(quantity.multiply(price).multiply(BigDecimal.valueOf(0.001)))
                    .sellerFee(quantity.multiply(price).multiply(BigDecimal.valueOf(0.001)))
                    .executedAt(Instant.now())
                    .status(Trade.TradeStatus.EXECUTED)
                    .build();

            return tradeRepository.save(trade)
                    .flatMap(savedTrade -> {
                        // Update order statuses
                        return updateOrderStatus(buyOrder, quantity, price)
                                .then(updateOrderStatus(sellOrder, quantity, price))
                                .then(publishTradeEvent(savedTrade))
                                .thenReturn(savedTrade);
                    });
        }).subscribeOn(Schedulers.boundedElastic());
    }

    /**
     * Get event history for CQRS read model
     */
    public Flux<TradingEvent> getEventHistory(String aggregateId) {
        return eventRepository.findByAggregateIdOrderByTimestampAsc(aggregateId);
    }

    // ---- Private helpers ----

    private Mono<Order> validateOrder(Order order) {
        if (order.getOrderType() == Order.OrderType.LIMIT && order.getPrice() == null) {
            return Mono.error(new IllegalArgumentException("Limit order requires a price"));
        }
        if (order.getOrderType() == Order.OrderType.STOP && order.getStopPrice() == null) {
            return Mono.error(new IllegalArgumentException("Stop order requires a stop price"));
        }
        if (order.getQuantity().compareTo(BigDecimal.ZERO) <= 0) {
            return Mono.error(new IllegalArgumentException("Order quantity must be positive"));
        }
        return Mono.just(order);
    }

    private Mono<Order> enrichOrder(Order order) {
        order.setId(UUID.randomUUID().toString());
        order.setStatus(Order.OrderStatus.PENDING);
        order.setFilledQuantity(BigDecimal.ZERO);
        order.setCreatedAt(Instant.now());
        order.setUpdatedAt(Instant.now());
        return Mono.just(order);
    }

    private Mono<Void> publishOrderEvent(Order order, String eventType) {
        TradingEvent event = TradingEvent.builder()
                .id(UUID.randomUUID().toString())
                .eventType(eventType)
                .aggregateId(order.getId())
                .aggregateType("ORDER")
                .version(1)
                .userId(order.getUserId())
                .symbol(order.getSymbol())
                .timestamp(Instant.now())
                .payload(orderToMap(order))
                .build();

        return eventRepository.save(event).then();
    }

    private Mono<Void> publishTradeEvent(Trade trade) {
        TradingEvent event = TradingEvent.builder()
                .id(UUID.randomUUID().toString())
                .eventType("TRADE_EXECUTED")
                .aggregateId(trade.getId())
                .aggregateType("TRADE")
                .version(1)
                .symbol(trade.getSymbol())
                .timestamp(Instant.now())
                .payload(tradeToMap(trade))
                .build();

        kafkaTemplate.send(TRADE_TOPIC, trade.getSymbol(), trade);
        return eventRepository.save(event).then();
    }

    private Mono<Order> updateOrderStatus(Order order, BigDecimal filledQty, BigDecimal fillPrice) {
        BigDecimal totalFilled = (order.getFilledQuantity() == null ? BigDecimal.ZERO : order.getFilledQuantity())
                .add(filledQty);
        order.setFilledQuantity(totalFilled);
        order.setAverageFilledPrice(fillPrice);

        if (totalFilled.compareTo(order.getQuantity()) >= 0) {
            order.setStatus(Order.OrderStatus.FILLED);
        } else {
            order.setStatus(Order.OrderStatus.PARTIALLY_FILLED);
        }
        order.setUpdatedAt(Instant.now());
        return orderRepository.save(order);
    }

    private boolean isCancellable(Order.OrderStatus status) {
        return status == Order.OrderStatus.PENDING
                || status == Order.OrderStatus.OPEN
                || status == Order.OrderStatus.PARTIALLY_FILLED;
    }

    private Map<String, Object> orderToMap(Order order) {
        Map<String, Object> map = new HashMap<>();
        map.put("id", order.getId());
        map.put("userId", order.getUserId());
        map.put("symbol", order.getSymbol());
        map.put("orderType", order.getOrderType().name());
        map.put("side", order.getOrderSide().name());
        map.put("quantity", order.getQuantity());
        map.put("price", order.getPrice());
        map.put("status", order.getStatus().name());
        return map;
    }

    private Map<String, Object> tradeToMap(Trade trade) {
        Map<String, Object> map = new HashMap<>();
        map.put("id", trade.getId());
        map.put("symbol", trade.getSymbol());
        map.put("quantity", trade.getQuantity());
        map.put("price", trade.getPrice());
        map.put("totalValue", trade.getTotalValue());
        map.put("executedAt", trade.getExecutedAt().toString());
        return map;
    }
}
