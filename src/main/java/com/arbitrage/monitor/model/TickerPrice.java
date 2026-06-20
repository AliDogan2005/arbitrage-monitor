package com.arbitrage.monitor.model;

public record TickerPrice (
    String exchange,
    String symbol,
    double price,
    long timestamp
) {}
