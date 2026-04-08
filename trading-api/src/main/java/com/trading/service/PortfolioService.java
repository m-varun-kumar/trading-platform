package com.trading.service;

import com.trading.model.Portfolio;
import com.trading.model.Trade;
import com.trading.repository.PortfolioRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class PortfolioService {

    private final PortfolioRepository portfolioRepository;

    public Mono<Portfolio> getPortfolio(String userId) {
        return portfolioRepository.findByUserId(userId)
                .switchIfEmpty(createDefaultPortfolio(userId));
    }

    public Mono<Portfolio> updatePortfolioOnTrade(Trade trade, String userId, boolean isBuyer) {
        return portfolioRepository.findByUserId(userId)
                .switchIfEmpty(createDefaultPortfolio(userId))
                .flatMap(portfolio -> {
                    Map<String, Portfolio.Holding> holdings =
                            portfolio.getHoldings() != null ? portfolio.getHoldings() : new HashMap<>();

                    if (isBuyer) {
                        // Add bought shares
                        Portfolio.Holding existing = holdings.get(trade.getSymbol());
                        if (existing == null) {
                            holdings.put(trade.getSymbol(), Portfolio.Holding.builder()
                                    .symbol(trade.getSymbol())
                                    .quantity(trade.getQuantity())
                                    .averageCost(trade.getPrice())
                                    .currentPrice(trade.getPrice())
                                    .marketValue(trade.getTotalValue())
                                    .unrealizedPnl(BigDecimal.ZERO)
                                    .unrealizedPnlPercent(BigDecimal.ZERO)
                                    .build());
                        } else {
                            // Calculate new average cost
                            BigDecimal totalCost = existing.getAverageCost().multiply(existing.getQuantity())
                                    .add(trade.getPrice().multiply(trade.getQuantity()));
                            BigDecimal newQuantity = existing.getQuantity().add(trade.getQuantity());
                            BigDecimal newAvgCost = totalCost.divide(newQuantity, 4, RoundingMode.HALF_UP);

                            existing.setQuantity(newQuantity);
                            existing.setAverageCost(newAvgCost);
                            existing.setCurrentPrice(trade.getPrice());
                            existing.setMarketValue(newQuantity.multiply(trade.getPrice()));
                        }

                        // Deduct cash (plus fee)
                        BigDecimal totalCost = trade.getTotalValue().add(trade.getBuyerFee());
                        portfolio.setCashBalance(portfolio.getCashBalance().subtract(totalCost));

                    } else {
                        // Remove sold shares
                        Portfolio.Holding existing = holdings.get(trade.getSymbol());
                        if (existing != null) {
                            BigDecimal newQuantity = existing.getQuantity().subtract(trade.getQuantity());

                            // Calculate realized PnL
                            BigDecimal realizedPnl = trade.getPrice().subtract(existing.getAverageCost())
                                    .multiply(trade.getQuantity());
                            portfolio.setRealizedPnl(
                                    portfolio.getRealizedPnl().add(realizedPnl));

                            if (newQuantity.compareTo(BigDecimal.ZERO) <= 0) {
                                holdings.remove(trade.getSymbol());
                            } else {
                                existing.setQuantity(newQuantity);
                                existing.setCurrentPrice(trade.getPrice());
                                existing.setMarketValue(newQuantity.multiply(trade.getPrice()));
                            }
                        }
                        // Add cash from sale (minus fee)
                        BigDecimal proceeds = trade.getTotalValue().subtract(trade.getSellerFee());
                        portfolio.setCashBalance(portfolio.getCashBalance().add(proceeds));
                    }

                    portfolio.setHoldings(holdings);
                    portfolio.setUpdatedAt(Instant.now());
                    recalculateTotals(portfolio);

                    return portfolioRepository.save(portfolio);
                });
    }

    private void recalculateTotals(Portfolio portfolio) {
        if (portfolio.getHoldings() == null) return;

        BigDecimal totalValue = portfolio.getHoldings().values().stream()
                .map(h -> h.getMarketValue() != null ? h.getMarketValue() : BigDecimal.ZERO)
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        BigDecimal totalCost = portfolio.getHoldings().values().stream()
                .map(h -> h.getAverageCost().multiply(h.getQuantity()))
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        portfolio.setCurrentValue(totalValue.add(portfolio.getCashBalance()));
        portfolio.setTotalInvested(totalCost);
        portfolio.setUnrealizedPnl(totalValue.subtract(totalCost));
    }

    private Mono<Portfolio> createDefaultPortfolio(String userId) {
        Portfolio portfolio = Portfolio.builder()
                .id(UUID.randomUUID().toString())
                .userId(userId)
                .cashBalance(new BigDecimal("1000000.00")) // 10 lakh virtual cash
                .holdings(new HashMap<>())
                .totalInvested(BigDecimal.ZERO)
                .currentValue(new BigDecimal("1000000.00"))
                .unrealizedPnl(BigDecimal.ZERO)
                .realizedPnl(BigDecimal.ZERO)
                .updatedAt(Instant.now())
                .build();
        return portfolioRepository.save(portfolio);
    }
}
