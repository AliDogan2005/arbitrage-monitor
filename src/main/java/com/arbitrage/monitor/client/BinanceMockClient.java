package com.arbitrage.monitor.client;

import com.arbitrage.monitor.model.TickerPrice;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.time.Duration;

@Slf4j
@Component
public class BinanceMockClient implements ExchangeWebSocketClient{

    @Override
    public Flux<TickerPrice> connect(){
        log.info("Connecting to Binance Mock WebSocket...");

        return Flux.interval(Duration.ofMillis(120))
                .map(tick -> new TickerPrice(
                        "Binance",
                        "BTC/USD",
                        50000.0 + (Math.random() * 100), // Random price around 50k
                        System.currentTimeMillis()
                ))
                .doOnSubscribe(subscription -> log.info("Binance stream started"))
                .share();
    }

}
