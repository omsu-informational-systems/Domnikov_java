package ru.domnikov.stockmarket.candle.domain;


import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

public record Candle(
        String runId,
        String groupId,
        String ticker,
        String timeframe,
        long sequenceNumber,
        Instant candleTime,
        LocalDate tradingDate,
        String sessionPhase,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        long volume,
        boolean isWarmup
) {}