package ru.domnikov.stockmarket.recommendation.domain;


import java.math.BigDecimal;

public record Recommendation(
        RecommendationSignal signal,
        double confidence,
        int suggestedQuantity,
        String dataQuality,
        String reason
) {}