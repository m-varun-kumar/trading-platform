package com.trading.repository;

import com.trading.model.Order;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.data.mongodb.repository.Query;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;

@Repository
public interface OrderRepository extends ReactiveMongoRepository<Order, String> {

    Flux<Order> findByUserId(String userId);

    Flux<Order> findBySymbolAndStatus(String symbol, Order.OrderStatus status);

    Flux<Order> findByUserIdAndStatus(String userId, Order.OrderStatus status);

    Flux<Order> findBySymbolAndStatusIn(String symbol, java.util.List<Order.OrderStatus> statuses);

    @Query("{ 'userId': ?0, 'createdAt': { $gte: ?1, $lte: ?2 } }")
    Flux<Order> findByUserIdAndDateRange(String userId, Instant from, Instant to);

    Mono<Long> countBySymbolAndStatus(String symbol, Order.OrderStatus status);

    @Query("{ 'status': { $in: ['PENDING', 'OPEN', 'PARTIALLY_FILLED'] }, 'expiresAt': { $lte: ?0 } }")
    Flux<Order> findExpiredOrders(Instant now);
}
