package com.trading.controller;

import com.trading.model.Portfolio;
import com.trading.service.PortfolioService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.security.Principal;

@RestController
@RequestMapping("/api/v1/portfolio")
@RequiredArgsConstructor
public class PortfolioController {

    private final PortfolioService portfolioService;

    @GetMapping
    public Mono<ResponseEntity<Portfolio>> getMyPortfolio(
            @AuthenticationPrincipal Principal principal) {
        return portfolioService.getPortfolio(principal.getName())
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }

    @GetMapping("/{userId}")
    public Mono<ResponseEntity<Portfolio>> getPortfolio(@PathVariable String userId) {
        return portfolioService.getPortfolio(userId)
                .map(ResponseEntity::ok)
                .defaultIfEmpty(ResponseEntity.notFound().build());
    }
}
