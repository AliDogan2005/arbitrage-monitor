package com.arbitrage.monitor.model;

public record TickerPrice (
    String exchangeNam,
    String symbol,
    double price,
    long timestamp
) {}
