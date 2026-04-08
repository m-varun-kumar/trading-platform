package com.trading.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.index.Indexed;

import java.math.BigDecimal;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collection = "trades")
public class Trade {

    @Id
    private String id;

    @Indexed
    private String buyOrderId;

    @Indexed
    private String sellOrderId;

    private String buyUserId;

    private String sellUserId;

    @Indexed
    private String symbol;

    private BigDecimal quantity;

    private BigDecimal price;

    private BigDecimal totalValue;

    private BigDecimal buyerFee;

    private BigDecimal sellerFee;

    @Indexed
    private Instant executedAt;

    private TradeStatus status;

    public enum TradeStatus {
        EXECUTED, SETTLED, FAILED
    }
}
