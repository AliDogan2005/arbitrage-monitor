package com.arbitrage.monitor.engine;

import com.arbitrage.monitor.client.ExchangeWebSocketClient;
import com.arbitrage.monitor.model.ArbitrageOpportunity;
import com.arbitrage.monitor.model.TickerPrice;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class PriceStreamAggregator {

    private final List<ExchangeWebSocketClient> clients;
    private final ArbitrageCalculator calculator;

    // The bridge to internal/UI websockets. We multicast the findings.
    private final Sinks.Many<ArbitrageOpportunity> outboundSink = Sinks.many().multicast().onBackpressureBuffer();

    @PostConstruct
    public void startEngine() {
        log.info("Starting Price Stream Aggregation...");

        // Start all client streams
        List<Flux<TickerPrice>> fluxes = clients.stream()
                .map(ExchangeWebSocketClient::connect)
                .toList();

        // Connect, merge, and react!
        Flux.merge(fluxes)
                .onBackpressureDrop(tick -> log.warn("Memory protection! Dropped tick: {}", tick))
                .mapNotNull(tick -> calculator.evaluate(tick).orElse(null))
                .doOnNext(opportunity -> {
                    log.info("🚨 ARBITRAGE ALERT! Buy {} at {} (${}), Sell at {} (${}) - Profit: {}%",
                            opportunity.symbol(),
                            opportunity.buyExchange(), String.format("%.2f", opportunity.buyPrice()),
                            opportunity.sellExchange(), String.format("%.2f", opportunity.sellPrice()),
                            String.format("%.4f", opportunity.percentageProfit()));

                    // Push to the internal channel for UI streaming
                    outboundSink.tryEmitNext(opportunity);
                })
                .subscribe(
                        // Pipeline is subscribed and running automatically via Spring lifecycle
                        op -> {},
                        error -> log.error("Catastrophic stream failure", error)
                );
    }

    public Flux<ArbitrageOpportunity> getArbitrageStream() {
        return outboundSink.asFlux();
    }
}