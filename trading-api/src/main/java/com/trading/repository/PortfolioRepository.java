package com.trading.repository;

import com.trading.model.Portfolio;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

@Repository
public interface PortfolioRepository extends ReactiveMongoRepository<Portfolio, String> {
    Mono<Portfolio> findByUserId(String userId);
}
