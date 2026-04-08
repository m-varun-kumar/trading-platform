package com.trading.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.index.Indexed;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import java.math.BigDecimal;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(collection = "orders")
public class Order {

    @Id
    private String id;

    @NotBlank
    @Indexed
    private String userId;

    @NotBlank
    @Indexed
    private String symbol;

    @NotNull
    private OrderType orderType;   // MARKET, LIMIT, STOP, STOP_LIMIT

    @NotNull
    private OrderSide side;        // BUY, SELL

    @NotNull
    @Positive
    private BigDecimal quantity;

    private BigDecimal price;       // null for MARKET orders

    private BigDecimal stopPrice;   // for STOP orders

    @Builder.Default
    private OrderStatus status = OrderStatus.PENDING;

    private BigDecimal filledQuantity;

    private BigDecimal averageFilledPrice;

    private String rejectionReason;

    @Indexed
    @CreatedDate
    private Instant createdAt;

    @LastModifiedDate
    private Instant updatedAt;

    private Instant expiresAt;

    private String clientOrderId;   // Client-provided order ID

    public enum OrderType {
        MARKET, LIMIT, STOP, STOP_LIMIT
    }

    public enum OrderSide {
        BUY, SELL
    }

    public enum OrderStatus {
        PENDING, OPEN, PARTIALLY_FILLED, FILLED, CANCELLED, REJECTED, EXPIRED
    }
}
