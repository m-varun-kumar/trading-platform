package com.trading.controller;

import com.trading.model.Order;
import com.trading.service.MarketDataService;
import com.trading.service.TradingService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Instant;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@WebFluxTest(TradingController.class)
@DisplayName("TradingController Integration Tests")
class TradingControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockBean
    private TradingService tradingService;

    @MockBean
    private MarketDataService marketDataService;

    @Test
    @WithMockUser(username = "testUser")
    @DisplayName("POST /api/v1/trading/orders - should place order successfully")
    void testPlaceOrder() {
        Order requestOrder = Order.builder()
                .symbol("RELIANCE")
                .orderType(Order.OrderType.LIMIT)
                .orderSide(Order.OrderSide.BUY)
                .quantity(new BigDecimal("10"))
                .price(new BigDecimal("2450.00"))
                .build();

        Order savedOrder = Order.builder()
                .id("order-001")
                .userId("testUser")
                .symbol("RELIANCE")
                .orderType(Order.OrderType.LIMIT)
                .orderSide(Order.OrderSide.BUY)
                .quantity(new BigDecimal("10"))
                .price(new BigDecimal("2450.00"))
                .status(Order.OrderStatus.PENDING)
                .createdAt(Instant.now())
                .build();

        when(tradingService.placeOrder(any(Order.class))).thenReturn(Mono.just(savedOrder));

        webTestClient.post()
                .uri("/api/v1/trading/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(requestOrder)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.id").isEqualTo("order-001")
                .jsonPath("$.symbol").isEqualTo("RELIANCE")
                .jsonPath("$.status").isEqualTo("PENDING");
    }

    @Test
    @WithMockUser(username = "testUser")
    @DisplayName("GET /api/v1/trading/orders - should return user orders")
    void testGetMyOrders() {
        Order order = Order.builder()
                .id("order-001")
                .userId("testUser")
                .symbol("TCS")
                .status(Order.OrderStatus.OPEN)
                .build();

        when(tradingService.getOrdersByUserId("testUser")).thenReturn(Flux.just(order));

        webTestClient.get()
                .uri("/api/v1/trading/orders")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(Order.class)
                .hasSize(1);
    }

    @Test
    @DisplayName("GET /api/v1/trading/market/symbols - should be public")
    void testGetSymbolsPublic() {
        when(marketDataService.getAvailableSymbols())
                .thenReturn(Flux.just("RELIANCE", "TCS", "INFY"));

        webTestClient.get()
                .uri("/api/v1/trading/market/symbols")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(String.class)
                .hasSize(3);
    }
}
