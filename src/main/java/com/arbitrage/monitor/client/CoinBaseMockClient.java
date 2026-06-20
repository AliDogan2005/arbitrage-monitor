package com.arbitrage.monitor.client;

import com.arbitrage.monitor.model.TickerPrice;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.time.Duration;

@Slf4j
@Component
public class CoinBaseMockClient implements ExchangeWebSocketClient{

    @Override
    public Flux<TickerPrice> connect(){
        log.info("Connecting to Coinbase Mock WebSocket...");

        return Flux.interval(Duration.ofMillis(100))
                .map(tick -> new TickerPrice(
                        "Coinbase",
                        "BTC/USD",
                        50050.0 + (Math.random() * 200), // Slightly different base/variance
                        System.currentTimeMillis()
                ))
                .doOnSubscribe(subscription -> log.info("Coinbase stream started"))
                .share();
    }
}
