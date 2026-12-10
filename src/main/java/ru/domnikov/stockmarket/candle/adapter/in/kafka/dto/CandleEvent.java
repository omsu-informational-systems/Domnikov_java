package ru.domnikov.stockmarket.candle.adapter.in.kafka.dto;

import java.time.Instant;

public record CandleEvent(
        String eventId,
        String eventType,
        String schemaVersion,
        Instant occurredAt,
        String correlationId,
        String causationId,
        String producer,
        CandlePayload payload
)
{}
