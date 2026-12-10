package ru.domnikov.stockmarket.recommendation.adapter.out.kafka.dto;

import java.util.Map;

public record RecommendationPayload(
        String recommendationId,
        String sourceEventId,
        String runId,
        String secretKey,
        String strategyId,
        String accountId,
        String groupId,
        String instrument,
        long sequenceNumber,
        String signal,
        double confidence,
        int suggestedQuantity,
        String dataQuality,
        String reason,
        long processingTimeMs,
        Map<String, Object> metadata
) {}