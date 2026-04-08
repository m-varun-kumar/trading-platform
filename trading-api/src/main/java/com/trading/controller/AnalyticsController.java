package com.trading.controller;

import com.trading.model.Trade;
import com.trading.repository.OrderRepository;
import com.trading.repository.TradeRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/analytics")
@RequiredArgsConstructor
public class AnalyticsController {

    private final TradeRepository tradeRepository;
    private final OrderRepository orderRepository;

    @GetMapping("/summary")
    public Mono<Map<String, Object>> getPlatformSummary() {
        Instant today = Instant.now().truncatedTo(ChronoUnit.DAYS);
        Instant now = Instant.now();

        return Mono.zip(
                tradeRepository.findBySymbolAndDateRange("RELIANCE", today, now).count(),
                orderRepository.countBySymbolAndStatus("RELIANCE", com.trading.model.Order.OrderStatus.OPEN),
                tradeRepository.findBySymbolAndDateRange("RELIANCE", today, now)
                        .map(Trade::getTotalValue)
                        .reduce(BigDecimal.ZERO, BigDecimal::add)
        ).map(tuple -> Map.of(
                "tradesToday", tuple.getT1(),
                "openOrders", tuple.getT2(),
                "volumeToday", tuple.getT3(),
                "timestamp", now.toString()
        ));
    }

    @GetMapping("/trades/{symbol}")
    public Flux<Trade> getTradeHistory(
            @PathVariable String symbol,
            @RequestParam(defaultValue = "24") int hours) {
        Instant from = Instant.now().minus(hours, ChronoUnit.HOURS);
        return tradeRepository.findBySymbolAndDateRange(symbol, from, Instant.now());
    }

    @GetMapping("/volume/{symbol}")
    public Mono<Map<String, Object>> getVolumeStats(@PathVariable String symbol) {
        Instant from = Instant.now().minus(24, ChronoUnit.HOURS);
        return tradeRepository.findBySymbolAndDateRange(symbol, from, Instant.now())
                .collectList()
                .map(trades -> {
                    BigDecimal totalVolume = trades.stream()
                            .map(Trade::getTotalValue)
                            .reduce(BigDecimal.ZERO, BigDecimal::add);
                    BigDecimal avgPrice = trades.isEmpty() ? BigDecimal.ZERO :
                            trades.stream().map(Trade::getPrice)
                                    .reduce(BigDecimal.ZERO, BigDecimal::add)
                                    .divide(BigDecimal.valueOf(trades.size()), 2, java.math.RoundingMode.HALF_UP);

                    return Map.of(
                            "symbol", symbol,
                            "totalTrades", trades.size(),
                            "totalVolume", totalVolume,
                            "averagePrice", avgPrice,
                            "period", "24h"
                    );
                });
    }
}
