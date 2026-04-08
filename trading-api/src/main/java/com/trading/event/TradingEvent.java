package com.trading.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.index.Indexed;

import java.time.Instant;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collection = "trading_events")
public class TradingEvent {

    @Id
    private String id;

    @Indexed
    private String eventType;       // ORDER_PLACED, ORDER_MATCHED, ORDER_CANCELLED, TRADE_EXECUTED

    @Indexed
    private String aggregateId;     // orderId or tradeId

    private String aggregateType;   // ORDER, TRADE, PORTFOLIO

    private Integer version;        // Event version for optimistic locking

    private Map<String, Object> payload;

    private String userId;

    @Indexed
    private String symbol;

    @Indexed
    private Instant timestamp;

    private String correlationId;   // For distributed tracing

    private Map<String, String> metadata;
}
