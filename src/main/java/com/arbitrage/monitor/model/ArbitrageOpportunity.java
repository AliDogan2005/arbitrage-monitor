package com.arbitrage.monitor.model;

public record ArbitrageOpportunity (
    String symbol,
    String buyExchange,
    double buyPrice,
    String sellExchange,
    double sellPrice,
    double percentageProfit,
    long timestamp
){}
