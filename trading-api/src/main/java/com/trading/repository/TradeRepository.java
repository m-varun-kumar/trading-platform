package com.trading.repository;

import com.trading.model.Trade;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.data.mongodb.repository.Query;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;

import java.time.Instant;

@Repository
public interface TradeRepository extends ReactiveMongoRepository<Trade, String> {

    Flux<Trade> findBySymbol(String symbol);

    Flux<Trade> findByBuyUserIdOrSellUserId(String buyUserId, String sellUserId);

    @Query("{ 'symbol': ?0, 'executedAt': { $gte: ?1, $lte: ?2 } }")
    Flux<Trade> findBySymbolAndDateRange(String symbol, Instant from, Instant to);

    @Query("{ '$or': [{ 'buyUserId': ?0 }, { 'sellUserId': ?0 }], 'executedAt': { $gte: ?1 } }")
    Flux<Trade> findRecentTradesByUserId(String userId, Instant from);
}
