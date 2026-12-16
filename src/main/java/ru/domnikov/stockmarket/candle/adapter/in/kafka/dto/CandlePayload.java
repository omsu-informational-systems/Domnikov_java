package ru.domnikov.stockmarket.candle.adapter.in.kafka.dto;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

public record CandlePayload (
        String runId,
        String groupId,
        Instrument instrument,
        String timeframe,
        Long sequenceNumber,
        Instant candleTime,
        LocalDate tradingDate,
        String sessionPhase,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        Integer volume,
        Boolean isWarmup
){
}
