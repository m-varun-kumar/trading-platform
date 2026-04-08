package com.trading.service;

import com.trading.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.PriorityBlockingQueue;

/**
 * High-performance in-memory order matching engine.
 * Uses Price-Time Priority (FIFO within price level).
 */
@Slf4j
@Service
public class OrderMatchingEngineService {

    // OrderBook per symbol: symbol -> OrderBook
    private final ConcurrentHashMap<String, OrderBook> orderBooks = new ConcurrentHashMap<>();

    /**
     * Match a single order against existing book
     */
    public Mono<OrderMatchResult> matchOrder(Order incomingOrder) {
        return Mono.fromCallable(() -> {
            OrderBook book = orderBooks.computeIfAbsent(
                    incomingOrder.getSymbol(), k -> new OrderBook());
            return book.match(incomingOrder);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    /**
     * Batch matching for high-throughput scenarios
     */
    public Flux<OrderMatchResult> matchOrders(Flux<Order> orders) {
        return orders.flatMap(this::matchOrder, 10); // concurrency 10
    }

    /**
     * Get current best bid/ask for a symbol
     */
    public Mono<BestPrices> getBestPrices(String symbol) {
        return Mono.fromCallable(() -> {
            OrderBook book = orderBooks.get(symbol);
            if (book == null) return new BestPrices(null, null);
            return new BestPrices(book.getBestBid(), book.getBestAsk());
        }).subscribeOn(Schedulers.boundedElastic());
    }

    // ---- Inner classes ----

    public static class OrderBook {
        // BUY orders sorted by price DESC, then time ASC (best bid first)
        private final PriorityBlockingQueue<Order> bids = new PriorityBlockingQueue<>(
                100,
                Comparator.comparing(Order::getPrice, Comparator.reverseOrder())
                        .thenComparing(Order::getCreatedAt)
        );

        // SELL orders sorted by price ASC, then time ASC (best ask first)
        private final PriorityBlockingQueue<Order> asks = new PriorityBlockingQueue<>(
                100,
                Comparator.comparing(Order::getPrice)
                        .thenComparing(Order::getCreatedAt)
        );

        public synchronized OrderMatchResult match(Order incoming) {
            List<MatchedTrade> matchedTrades = new ArrayList<>();

            if (incoming.getOrderSide() == Order.OrderSide.BUY) {
                matchAgainstAsks(incoming, matchedTrades);
                if (incoming.getStatus() != Order.OrderStatus.FILLED
                        && incoming.getOrderType() != Order.OrderType.MARKET) {
                    bids.add(incoming); // Add unfilled limit buy to book
                }
            } else {
                matchAgainstBids(incoming, matchedTrades);
                if (incoming.getStatus() != Order.OrderStatus.FILLED
                        && incoming.getOrderType() != Order.OrderType.MARKET) {
                    asks.add(incoming);
                }
            }

            return new OrderMatchResult(incoming, matchedTrades);
        }

        private void matchAgainstAsks(Order buyOrder, List<MatchedTrade> trades) {
            BigDecimal remaining = buyOrder.getQuantity()
                    .subtract(buyOrder.getFilledQuantity() == null ? BigDecimal.ZERO : buyOrder.getFilledQuantity());

            while (!asks.isEmpty() && remaining.compareTo(BigDecimal.ZERO) > 0) {
                Order bestAsk = asks.peek();
                if (bestAsk == null) break;

                boolean priceMatch = buyOrder.getOrderType() == Order.OrderType.MARKET
                        || (buyOrder.getPrice() != null && buyOrder.getPrice().compareTo(bestAsk.getPrice()) >= 0);

                if (!priceMatch) break;

                asks.poll();
                BigDecimal fillQty = remaining.min(
                        bestAsk.getQuantity().subtract(
                                bestAsk.getFilledQuantity() == null ? BigDecimal.ZERO : bestAsk.getFilledQuantity()
                        )
                );

                trades.add(new MatchedTrade(buyOrder.getId(), bestAsk.getId(), fillQty, bestAsk.getPrice()));
                remaining = remaining.subtract(fillQty);

                if (fillQty.compareTo(bestAsk.getQuantity()) < 0) {
                    asks.add(bestAsk); // Partially filled, put back
                }
            }

            if (remaining.compareTo(BigDecimal.ZERO) == 0) {
                buyOrder.setStatus(Order.OrderStatus.FILLED);
            } else if (remaining.compareTo(buyOrder.getQuantity()) < 0) {
                buyOrder.setStatus(Order.OrderStatus.PARTIALLY_FILLED);
            }
        }

        private void matchAgainstBids(Order sellOrder, List<MatchedTrade> trades) {
            BigDecimal remaining = sellOrder.getQuantity()
                    .subtract(sellOrder.getFilledQuantity() == null ? BigDecimal.ZERO : sellOrder.getFilledQuantity());

            while (!bids.isEmpty() && remaining.compareTo(BigDecimal.ZERO) > 0) {
                Order bestBid = bids.peek();
                if (bestBid == null) break;

                boolean priceMatch = sellOrder.getOrderType() == Order.OrderType.MARKET
                        || (sellOrder.getPrice() != null && sellOrder.getPrice().compareTo(bestBid.getPrice()) <= 0);

                if (!priceMatch) break;

                bids.poll();
                BigDecimal fillQty = remaining.min(
                        bestBid.getQuantity().subtract(
                                bestBid.getFilledQuantity() == null ? BigDecimal.ZERO : bestBid.getFilledQuantity()
                        )
                );

                trades.add(new MatchedTrade(bestBid.getId(), sellOrder.getId(), fillQty, bestBid.getPrice()));
                remaining = remaining.subtract(fillQty);

                if (fillQty.compareTo(bestBid.getQuantity()) < 0) {
                    bids.add(bestBid);
                }
            }

            if (remaining.compareTo(BigDecimal.ZERO) == 0) {
                sellOrder.setStatus(Order.OrderStatus.FILLED);
            } else if (remaining.compareTo(sellOrder.getQuantity()) < 0) {
                sellOrder.setStatus(Order.OrderStatus.PARTIALLY_FILLED);
            }
        }

        public BigDecimal getBestBid() {
            Order top = bids.peek();
            return top != null ? top.getPrice() : null;
        }

        public BigDecimal getBestAsk() {
            Order top = asks.peek();
            return top != null ? top.getPrice() : null;
        }
    }

    public record MatchedTrade(String buyOrderId, String sellOrderId, BigDecimal quantity, BigDecimal price) {}

    public record OrderMatchResult(Order order, List<MatchedTrade> matchedTrades) {
        public boolean hasMatches() { return !matchedTrades.isEmpty(); }
    }

    public record BestPrices(BigDecimal bid, BigDecimal ask) {}
}
