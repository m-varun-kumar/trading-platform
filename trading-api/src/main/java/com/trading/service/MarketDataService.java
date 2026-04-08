package com.trading.service;

import com.trading.model.MarketData;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class MarketDataService {

    private final ReactiveRedisTemplate<String, Object> redisTemplate;

    // Live data sinks per symbol (multicast hot publishers)
    private final Map<String, Sinks.Many<MarketData>> marketDataSinks = new ConcurrentHashMap<>();

    // Simulated base prices
    private static final Map<String, BigDecimal> BASE_PRICES = Map.of(
            "RELIANCE", new BigDecimal("2450.00"),
            "TCS", new BigDecimal("3890.00"),
            "INFY", new BigDecimal("1620.00"),
            "HDFC", new BigDecimal("1710.00"),
            "WIPRO", new BigDecimal("480.00"),
            "HCLTECH", new BigDecimal("1540.00"),
            "ITC", new BigDecimal("450.00"),
            "BAJFINANCE", new BigDecimal("7200.00"),
            "SBIN", new BigDecimal("810.00"),
            "ICICIBANK", new BigDecimal("1180.00")
    );

    private final Random random = new Random();

    public MarketDataService(ReactiveRedisTemplate<String, Object> redisTemplate) {
        this.redisTemplate = redisTemplate;
        initializeMarketDataSimulator();
    }

    /**
     * Get live market data stream for a symbol
     */
    public Flux<MarketData> getLiveMarketData(String symbol) {
        Sinks.Many<MarketData> sink = marketDataSinks.computeIfAbsent(
                symbol, k -> Sinks.many().multicast().onBackpressureBuffer(256)
        );
        return sink.asFlux();
    }

    /**
     * Get snapshot for a symbol (cached in Redis)
     */
    public Mono<MarketData> getMarketSnapshot(String symbol) {
        String key = "market:snapshot:" + symbol;
        return redisTemplate.opsForValue().get(key)
                .cast(MarketData.class)
                .switchIfEmpty(Mono.just(generateMarketData(symbol)));
    }

    /**
     * Get all available symbols
     */
    public Flux<String> getAvailableSymbols() {
        return Flux.fromIterable(BASE_PRICES.keySet());
    }

    /**
     * Publish market data update (called by matching engine when trade occurs)
     */
    public Mono<Void> publishMarketUpdate(MarketData data) {
        String key = "market:snapshot:" + data.getSymbol();
        return redisTemplate.opsForValue()
                .set(key, data, Duration.ofSeconds(60))
                .doOnSuccess(b -> {
                    Sinks.Many<MarketData> sink = marketDataSinks.get(data.getSymbol());
                    if (sink != null) {
                        sink.tryEmitNext(data);
                    }
                }).then();
    }

    // ---- Simulator ----

    private void initializeMarketDataSimulator() {
        // Simulate real-time market data for each symbol
        BASE_PRICES.keySet().forEach(symbol -> {
            Sinks.Many<MarketData> sink = marketDataSinks.computeIfAbsent(
                    symbol, k -> Sinks.many().multicast().onBackpressureBuffer(256)
            );

            // Emit market data every 500ms per symbol
            Flux.interval(Duration.ofMillis(500 + random.nextInt(500)))
                    .map(tick -> generateMarketData(symbol))
                    .doOnNext(data -> {
                        // Cache in Redis
                        redisTemplate.opsForValue()
                                .set("market:snapshot:" + symbol, data, Duration.ofSeconds(60))
                                .subscribe();
                        sink.tryEmitNext(data);
                    })
                    .subscribe(
                            data -> {},
                            err -> log.error("Market data simulator error for {}: {}", symbol, err.getMessage())
                    );
        });

        log.info("Market data simulator initialized for {} symbols", BASE_PRICES.size());
    }

    private MarketData generateMarketData(String symbol) {
        BigDecimal basePrice = BASE_PRICES.getOrDefault(symbol, new BigDecimal("1000.00"));

        // Simulate price movement ±0.5%
        double changePercent = (random.nextDouble() - 0.5) * 1.0;
        BigDecimal change = basePrice.multiply(BigDecimal.valueOf(changePercent / 100))
                .setScale(2, RoundingMode.HALF_UP);
        BigDecimal lastPrice = basePrice.add(change).setScale(2, RoundingMode.HALF_UP);
        BigDecimal spread = lastPrice.multiply(BigDecimal.valueOf(0.0005)).setScale(2, RoundingMode.HALF_UP);

        return MarketData.builder()
                .id(UUID.randomUUID().toString())
                .symbol(symbol)
                .lastPrice(lastPrice)
                .bidPrice(lastPrice.subtract(spread))
                .askPrice(lastPrice.add(spread))
                .open(basePrice)
                .high(lastPrice.max(basePrice))
                .low(lastPrice.min(basePrice))
                .close(basePrice)
                .volume(BigDecimal.valueOf(random.nextLong(100000, 5000000)))
                .change(change)
                .changePercent(BigDecimal.valueOf(changePercent).setScale(4, RoundingMode.HALF_UP))
                .totalTrades((long) random.nextInt(1000, 50000))
                .timestamp(Instant.now())
                .exchange("NSE")
                .build();
    }
}
