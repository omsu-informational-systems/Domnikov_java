package ru.domnikov.stockmarket.recommendation.domain;

public record Recommendation(
        RecommendationSignal signal,
        double confidence,
        int suggestedQuantity,
        String dataQuality,
        String reason
) {}