package com.arbitrage.monitor.engine;


import com.arbitrage.monitor.model.ArbitrageOpportunity;
import com.arbitrage.monitor.model.TickerPrice;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class ArbitrageCalculator {

    private static final double MIN_PROFIT_THRESHOLD = 0.5;
    private final Cache<String, Map<String, TickerPrice>> priceMatrix = Caffeine.newBuilder()
            .expireAfterWrite(Duration.ofSeconds(5))
            .build();

    public Optional<ArbitrageOpportunity> evaluate(TickerPrice newTick) {
        Map<String, TickerPrice> exchangePrice = priceMatrix.get(
                newTick.symbol(),
                k -> new ConcurrentHashMap<>()
        );

        exchangePrice.put(newTick.exchange(), newTick);


        for (Map.Entry<String, TickerPrice> entry : exchangePrice.entrySet()) {
            if (entry.getKey().equals(newTick.exchange())) continue;

            TickerPrice otherTick = entry.getValue();

            double buyHereSellThereProfit = calculateProfit(newTick.price(), otherTick.price());
            if (buyHereSellThereProfit >= MIN_PROFIT_THRESHOLD) {
                return buildOpportunity(newTick, otherTick, buyHereSellThereProfit);
            }

            // Scenario 2: Buy there, Sell here
            double buyThereSellHereProfit = calculateProfit(otherTick.price(), newTick.price());
            if (buyThereSellHereProfit >= MIN_PROFIT_THRESHOLD) {
                return buildOpportunity(otherTick, newTick, buyThereSellHereProfit);
            }
        }
        return Optional.empty();
    }

    private double calculateProfit(double buyPrice, double sellPrice) {
        return ((sellPrice - buyPrice) / buyPrice) * 100.0;
    }

    private Optional<ArbitrageOpportunity> buildOpportunity(TickerPrice buyTick, TickerPrice sellTick, double profit){
        return Optional.of(new ArbitrageOpportunity(
                buyTick.symbol(),
                buyTick.exchange(), buyTick.price(),
                sellTick.exchange(), sellTick.price(),
                profit,
                System.currentTimeMillis()
        ));
    }
}
