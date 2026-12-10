package ru.domnikov.stockmarket.recommendation.adapter.out.kafka.dto;

import java.time.Instant;

public record RecommendationEvent(
        String eventId,
        String eventType,
        String schemaVersion,
        Instant occurredAt,
        String correlationId,
        String causationId,
        String producer,
        RecommendationPayload payload
) {}