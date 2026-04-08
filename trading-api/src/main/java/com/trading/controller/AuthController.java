package com.trading.controller;

import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/api/v1/auth")
public class AuthController {

    @Value("${app.jwt.secret:mySecretKeyForJWTSigningTradingPlatform2024!}")
    private String jwtSecret;

    @Value("${app.jwt.expiration:86400000}")
    private Long jwtExpiration;

    @PostMapping("/login")
    public Mono<ResponseEntity<Map<String, Object>>> login(@RequestBody LoginRequest request) {
        // In production, validate against a user store
        // This is a simplified demo implementation
        if (isValidCredentials(request.getUsername(), request.getPassword())) {
            String token = generateToken(request.getUsername(), "USER");
            return Mono.just(ResponseEntity.ok(Map.of(
                    "token", token,
                    "userId", request.getUsername(),
                    "expiresIn", jwtExpiration / 1000
            )));
        }
        return Mono.just(ResponseEntity.status(401).body(Map.of("error", "Invalid credentials")));
    }

    @PostMapping("/register")
    public Mono<ResponseEntity<Map<String, Object>>> register(@RequestBody RegisterRequest request) {
        // Demo: accept any registration
        String token = generateToken(request.getUsername(), "USER");
        return Mono.just(ResponseEntity.ok(Map.of(
                "token", token,
                "userId", request.getUsername(),
                "message", "Registration successful"
        )));
    }

    private boolean isValidCredentials(String username, String password) {
        // Demo credentials - replace with DB lookup in production
        return username != null && password != null
                && !username.isBlank() && password.length() >= 4;
    }

    private String generateToken(String userId, String role) {
        SecretKey key = Keys.hmacShaKeyFor(jwtSecret.getBytes(StandardCharsets.UTF_8));
        return Jwts.builder()
                .subject(userId)
                .claim("role", role)
                .issuedAt(new Date())
                .expiration(new Date(System.currentTimeMillis() + jwtExpiration))
                .signWith(key)
                .compact();
    }

    public record LoginRequest(String username, String password) {}
    public record RegisterRequest(String username, String password, String email) {}
}
