package com.trading.repository;

import com.trading.event.TradingEvent;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;

import java.time.Instant;

@Repository
public interface TradingEventRepository extends ReactiveMongoRepository<TradingEvent, String> {

    Flux<TradingEvent> findByAggregateIdOrderByTimestampAsc(String aggregateId);

    Flux<TradingEvent> findByEventTypeAndSymbolAndTimestampBetween(
            String eventType, String symbol, Instant from, Instant to);

    Flux<TradingEvent> findByUserIdOrderByTimestampDesc(String userId);
}
