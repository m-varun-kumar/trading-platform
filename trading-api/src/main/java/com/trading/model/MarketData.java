package com.trading.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.math.BigDecimal;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collection = "market_data")
public class MarketData {

    @Id
    private String id;

    private String symbol;

    private BigDecimal open;

    private BigDecimal high;

    private BigDecimal low;

    private BigDecimal close;

    private BigDecimal lastPrice;

    private BigDecimal bidPrice;

    private BigDecimal askPrice;

    private BigDecimal volume;

    private BigDecimal change;

    private BigDecimal changePercent;

    private Long totalTrades;

    private Instant timestamp;

    private String exchange;
}
