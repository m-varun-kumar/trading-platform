package com.trading.websocket;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.trading.model.MarketData;
import com.trading.model.Order;
import com.trading.service.MarketDataService;
import com.trading.service.TradingService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Component
@RequiredArgsConstructor
public class TradingWebSocketHandler implements WebSocketHandler {

    private final ObjectMapper objectMapper;
    private final TradingService tradingService;
    private final MarketDataService marketDataService;

    // Active sessions
    private final Map<String, WebSocketSession> sessions = new ConcurrentHashMap<>();

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        String sessionId = session.getId();
        sessions.put(sessionId, session);
        log.info("WebSocket connected: {}", sessionId);

        // Heartbeat every 30 seconds
        Flux<WebSocketMessage> heartbeat = Flux.interval(Duration.ofSeconds(30))
                .map(tick -> session.textMessage("{\"type\":\"HEARTBEAT\",\"timestamp\":" + System.currentTimeMillis() + "}"));

        // Process incoming messages
        Flux<WebSocketMessage> responses = session.receive()
                .map(WebSocketMessage::getPayloadAsText)
                .flatMap(payload -> handleMessage(session, payload))
                .onErrorContinue((err, obj) ->
                        log.error("WebSocket message error: {}", err.getMessage()));

        // Merge heartbeat + responses
        Flux<WebSocketMessage> outbound = Flux.merge(heartbeat, responses);

        return session.send(outbound)
                .doFinally(sig -> {
                    sessions.remove(sessionId);
                    log.info("WebSocket disconnected: {}", sessionId);
                });
    }

    private Mono<WebSocketMessage> handleMessage(WebSocketSession session, String payload) {
        try {
            WebSocketRequest request = objectMapper.readValue(payload, WebSocketRequest.class);

            return switch (request.getType()) {
                case "SUBSCRIBE_MARKET" -> {
                    // Start streaming market data for requested symbol
                    String symbol = (String) request.getData().get("symbol");
                    yield marketDataService.getLiveMarketData(symbol)
                            .sample(Duration.ofMillis(200))
                            .next()
                            .map(data -> {
                                try {
                                    String json = objectMapper.writeValueAsString(
                                            Map.of("type", "MARKET_DATA", "data", data));
                                    return session.textMessage(json);
                                } catch (JsonProcessingException e) {
                                    return session.textMessage("{\"type\":\"ERROR\",\"message\":\"Serialization error\"}");
                                }
                            });
                }
                case "PLACE_ORDER" -> {
                    Order order = objectMapper.convertValue(request.getData(), Order.class);
                    yield tradingService.placeOrder(order)
                            .map(o -> {
                                try {
                                    return session.textMessage(objectMapper.writeValueAsString(
                                            Map.of("type", "ORDER_PLACED", "data", o)));
                                } catch (JsonProcessingException e) {
                                    return session.textMessage("{\"type\":\"ERROR\",\"message\":\"Serialization error\"}");
                                }
                            });
                }
                case "CANCEL_ORDER" -> {
                    String orderId = (String) request.getData().get("orderId");
                    String userId = (String) request.getData().get("userId");
                    yield tradingService.cancelOrder(orderId, userId)
                            .map(o -> {
                                try {
                                    return session.textMessage(objectMapper.writeValueAsString(
                                            Map.of("type", "ORDER_CANCELLED", "data", o)));
                                } catch (JsonProcessingException e) {
                                    return session.textMessage("{\"type\":\"ERROR\",\"message\":\"Serialization error\"}");
                                }
                            });
                }
                default -> Mono.just(session.textMessage(
                        "{\"type\":\"ERROR\",\"message\":\"Unknown message type: " + request.getType() + "\"}"));
            };

        } catch (JsonProcessingException e) {
            log.error("Failed to parse WebSocket message: {}", e.getMessage());
            return Mono.just(session.textMessage("{\"type\":\"ERROR\",\"message\":\"Invalid message format\"}"));
        }
    }

    /**
     * Broadcast message to all connected sessions
     */
    public void broadcast(String message) {
        sessions.values().forEach(session -> {
            if (session.isOpen()) {
                session.send(Mono.just(session.textMessage(message))).subscribe();
            }
        });
    }

    public int getConnectedSessions() {
        return sessions.size();
    }

    // Inner request DTO
    public static class WebSocketRequest {
        private String type;
        private Map<String, Object> data;

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public Map<String, Object> getData() { return data; }
        public void setData(Map<String, Object> data) { this.data = data; }
    }
}
