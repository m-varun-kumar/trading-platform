package com.trading.config;

import com.trading.model.Trade;
import com.trading.service.PortfolioService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class TradeEventConsumer {

    private final PortfolioService portfolioService;

    @KafkaListener(topics = "trading.trades", groupId = "portfolio-updater")
    public void onTradeExecuted(Trade trade) {
        log.info("Trade received: {} {} @ {}", trade.getSymbol(), trade.getQuantity(), trade.getPrice());

        // Update buyer portfolio
        portfolioService.updatePortfolioOnTrade(trade, trade.getBuyUserId(), true)
                .subscribe(
                        p -> log.debug("Buyer portfolio updated: {}", trade.getBuyUserId()),
                        e -> log.error("Failed to update buyer portfolio: {}", e.getMessage())
                );

        // Update seller portfolio
        portfolioService.updatePortfolioOnTrade(trade, trade.getSellUserId(), false)
                .subscribe(
                        p -> log.debug("Seller portfolio updated: {}", trade.getSellUserId()),
                        e -> log.error("Failed to update seller portfolio: {}", e.getMessage())
                );
    }
}
