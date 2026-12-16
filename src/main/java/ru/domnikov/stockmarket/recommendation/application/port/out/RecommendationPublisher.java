package ru.domnikov.stockmarket.recommendation.application.port.out;

import ru.domnikov.stockmarket.candle.domain.Candle;
import ru.domnikov.stockmarket.recommendation.domain.Recommendation;

public interface RecommendationPublisher {

    void publish(
            Recommendation recommendation,
            Candle candle,
            String sourceEventId,
            String correlationId,
            long processingTimeMs
    );
}