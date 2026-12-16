package ru.domnikov.stockmarket.candle.adapter.in.kafka.dto;

public record Instrument(
        String ticker,
        String figi,
        String currency,
        Integer lotSize
) { }
