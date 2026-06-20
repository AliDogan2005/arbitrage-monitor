package com.arbitrage.monitor.client;

import com.arbitrage.monitor.model.TickerPrice;
import reactor.core.publisher.Flux;

public interface ExchangeWebSocketClient {
    Flux<TickerPrice> connect();
}
