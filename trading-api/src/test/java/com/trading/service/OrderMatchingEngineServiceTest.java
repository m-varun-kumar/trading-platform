package com.trading.service;

import com.trading.model.Order;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("OrderMatchingEngine Unit Tests")
class OrderMatchingEngineServiceTest {

    private OrderMatchingEngineService engine;

    @BeforeEach
    void setUp() {
        engine = new OrderMatchingEngineService();
    }

    private Order buildOrder(String id, Order.OrderSide side, String symbol,
                              BigDecimal qty, BigDecimal price, Order.OrderType type) {
        return Order.builder()
                .id(id)
                .userId("user-" + id)
                .symbol(symbol)
                .orderSide(side)
                .orderType(type)
                .quantity(qty)
                .price(price)
                .filledQuantity(BigDecimal.ZERO)
                .status(Order.OrderStatus.OPEN)
                .createdAt(Instant.now())
                .build();
    }

    @Test
    @DisplayName("Limit buy order should match against lower-priced sell order")
    void testLimitBuyMatchesSell() {
        Order sellOrder = buildOrder("sell-1", Order.OrderSide.SELL, "RELIANCE",
                new BigDecimal("10"), new BigDecimal("2450.00"), Order.OrderType.LIMIT);

        // Put sell order in book first
        StepVerifier.create(engine.matchOrder(sellOrder))
                .expectNextMatches(result -> !result.hasMatches()) // no match yet
                .verifyComplete();

        // Now send buy order at same price
        Order buyOrder = buildOrder("buy-1", Order.OrderSide.BUY, "RELIANCE",
                new BigDecimal("10"), new BigDecimal("2450.00"), Order.OrderType.LIMIT);

        StepVerifier.create(engine.matchOrder(buyOrder))
                .expectNextMatches(result -> {
                    assertTrue(result.hasMatches());
                    assertEquals(1, result.matchedTrades().size());
                    assertEquals(new BigDecimal("10"), result.matchedTrades().get(0).quantity());
                    return true;
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("Market buy order should match against best ask immediately")
    void testMarketBuyMatchesImmediately() {
        // Add sell orders to the book
        Order sell1 = buildOrder("sell-1", Order.OrderSide.SELL, "TCS",
                new BigDecimal("5"), new BigDecimal("3890.00"), Order.OrderType.LIMIT);
        Order sell2 = buildOrder("sell-2", Order.OrderSide.SELL, "TCS",
                new BigDecimal("5"), new BigDecimal("3895.00"), Order.OrderType.LIMIT);

        engine.matchOrder(sell1).block();
        engine.matchOrder(sell2).block();

        // Market buy should match at best price first
        Order marketBuy = buildOrder("buy-1", Order.OrderSide.BUY, "TCS",
                new BigDecimal("5"), null, Order.OrderType.MARKET);

        StepVerifier.create(engine.matchOrder(marketBuy))
                .expectNextMatches(result -> {
                    assertTrue(result.hasMatches());
                    // Should match at 3890 (best ask)
                    assertEquals(new BigDecimal("3890.00"),
                            result.matchedTrades().get(0).price());
                    return true;
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("Partial fill - buy order larger than sell order")
    void testPartialFill() {
        Order sellOrder = buildOrder("sell-1", Order.OrderSide.SELL, "INFY",
                new BigDecimal("5"), new BigDecimal("1620.00"), Order.OrderType.LIMIT);
        engine.matchOrder(sellOrder).block();

        // Buy 10 but only 5 available
        Order buyOrder = buildOrder("buy-1", Order.OrderSide.BUY, "INFY",
                new BigDecimal("10"), new BigDecimal("1620.00"), Order.OrderType.LIMIT);

        StepVerifier.create(engine.matchOrder(buyOrder))
                .expectNextMatches(result -> {
                    assertTrue(result.hasMatches());
                    assertEquals(new BigDecimal("5"), result.matchedTrades().get(0).quantity());
                    assertEquals(Order.OrderStatus.PARTIALLY_FILLED, result.order().getStatus());
                    return true;
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("Buy order should not match if price below best ask")
    void testNoMatchWhenPriceTooLow() {
        Order sellOrder = buildOrder("sell-1", Order.OrderSide.SELL, "HDFC",
                new BigDecimal("10"), new BigDecimal("1710.00"), Order.OrderType.LIMIT);
        engine.matchOrder(sellOrder).block();

        // Buy at lower price - should NOT match
        Order buyOrder = buildOrder("buy-1", Order.OrderSide.BUY, "HDFC",
                new BigDecimal("10"), new BigDecimal("1700.00"), Order.OrderType.LIMIT);

        StepVerifier.create(engine.matchOrder(buyOrder))
                .expectNextMatches(result -> !result.hasMatches())
                .verifyComplete();
    }

    @Test
    @DisplayName("getBestPrices should return correct bid/ask after orders placed")
    void testGetBestPrices() {
        Order sell = buildOrder("s1", Order.OrderSide.SELL, "WIPRO",
                new BigDecimal("10"), new BigDecimal("480.00"), Order.OrderType.LIMIT);
        Order buy = buildOrder("b1", Order.OrderSide.BUY, "WIPRO",
                new BigDecimal("10"), new BigDecimal("479.00"), Order.OrderType.LIMIT);

        engine.matchOrder(sell).block();
        engine.matchOrder(buy).block();

        StepVerifier.create(engine.getBestPrices("WIPRO"))
                .expectNextMatches(prices -> {
                    assertEquals(new BigDecimal("479.00"), prices.bid());
                    assertEquals(new BigDecimal("480.00"), prices.ask());
                    return true;
                })
                .verifyComplete();
    }
}
