package com.trading.controller;

import com.trading.model.MarketData;
import com.trading.model.Order;
import com.trading.model.Trade;
import com.trading.service.MarketDataService;
import com.trading.service.TradingService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.security.Principal;
import java.time.Duration;

@Slf4j
@RestController
@RequestMapping("/api/v1/trading")
@RequiredArgsConstructor
public class TradingController {

    private final TradingService tradingService;
    private final MarketDataService marketDataService;

    // ---- Order Endpoints ----

    @PostMapping("/orders")
    public Mono<ResponseEntity<Order>> placeOrder(
            @Valid @RequestBody Order orderRequest,
            @AuthenticationPrincipal Principal principal) {
        orderRequest.setUserId(principal.getName());
        return tradingService.placeOrder(orderRequest)
                .map(order -> ResponseEntity.ok(order))
                .doOnError(e -> log.error("Order placement failed: {}", e.getMessage()));
    }

    @GetMapping("/orders")
    public Flux<Order> getMyOrders(@AuthenticationPrincipal Principal principal) {
        return tradingService.getOrdersByUserId(principal.getName());
    }

    @GetMapping("/orders/{orderId}")
    public Mono<ResponseEntity<Order>> getOrderById(
            @PathVariable String orderId,
            @AuthenticationPrincipal Principal principal) {
        return tradingService.getOrdersByUserId(principal.getName())
                .filter(o -> o.getId().equals(orderId))
                .next()
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @DeleteMapping("/orders/{orderId}")
    public Mono<ResponseEntity<Order>> cancelOrder(
            @PathVariable String orderId,
            @AuthenticationPrincipal Principal principal) {
        return tradingService.cancelOrder(orderId, principal.getName())
                .map(ResponseEntity::ok)
                .onErrorReturn(ResponseEntity.badRequest().build());
    }

    @GetMapping("/orderbook/{symbol}")
    public Flux<Order> getOrderBook(@PathVariable String symbol) {
        return tradingService.getOrderBook(symbol);
    }

    // ---- Trade Endpoints ----

    @GetMapping("/trades/{symbol}")
    public Flux<Trade> getRecentTrades(@PathVariable String symbol) {
        return tradingService.getRecentTrades(symbol);
    }

    // ---- Market Data Endpoints ----

    @GetMapping("/market/{symbol}")
    public Mono<MarketData> getMarketSnapshot(@PathVariable String symbol) {
        return marketDataService.getMarketSnapshot(symbol);
    }

    @GetMapping("/market/symbols")
    public Flux<String> getSymbols() {
        return marketDataService.getAvailableSymbols();
    }

    /**
     * SSE stream - throttled at 100ms
     */
    @GetMapping(value = "/market/stream/{symbol}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<MarketData>> streamMarketData(@PathVariable String symbol) {
        return marketDataService.getLiveMarketData(symbol)
                .sample(Duration.ofMillis(100))
                .map(data -> ServerSentEvent.<MarketData>builder()
                        .event("market-data")
                        .data(data)
                        .build())
                .doOnError(e -> log.error("SSE stream error for {}: {}", symbol, e.getMessage()));
    }

    /**
     * Raw reactive Flux (useful for WebClient consumers)
     */
    @GetMapping(value = "/market/data/{symbol}", produces = MediaType.APPLICATION_NDJSON_VALUE)
    public Flux<MarketData> getMarketDataStream(@PathVariable String symbol) {
        return marketDataService.getLiveMarketData(symbol)
                .delayElements(Duration.ofMillis(100));
    }

    // ---- Event Sourcing / CQRS Read Model ----

    @GetMapping("/events/{aggregateId}")
    public Flux<?> getEventHistory(@PathVariable String aggregateId) {
        return tradingService.getEventHistory(aggregateId);
    }
}
