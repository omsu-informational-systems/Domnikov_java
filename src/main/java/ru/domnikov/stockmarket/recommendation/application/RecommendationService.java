
package ru.domnikov.stockmarket.recommendation.application;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import ru.domnikov.stockmarket.candle.domain.Candle;
import ru.domnikov.stockmarket.registration.application.RegistrationState;
import ru.domnikov.stockmarket.recommendation.application.port.out.RecommendationPublisher;
import ru.domnikov.stockmarket.recommendation.domain.Recommendation;
import ru.domnikov.stockmarket.recommendation.domain.RecommendationSignal;

@Slf4j
@Service
@RequiredArgsConstructor
public class RecommendationService {

    private final RecommendationPublisher recommendationPublisher;
    private final RegistrationState registrationState;

    public void createAndPublishHold(
            Candle candle,
            String sourceEventId,
            String correlationId
    ) {

        if (!registrationState.isRegistered()) {
            log.warn(
                    "Cannot publish recommendation: service is not registered. sourceEventId={}",
                    sourceEventId
            );
            return;
        }

        long startedAt = System.nanoTime();

        Recommendation recommendation = new Recommendation(
                RecommendationSignal.HOLD,
                0.0,
                0,
                "OK",
                "Strategy has no trading signal yet."
        );

        long processingTimeMs =
                (System.nanoTime() - startedAt) / 1_000_000;

        long publishStartedAt = System.nanoTime();

        recommendationPublisher.publish(
                recommendation,
                candle,
                sourceEventId,
                correlationId,
                processingTimeMs
        );

        long totalDurationMs =
                (System.nanoTime() - publishStartedAt) / 1_000_000;

        log.info(
                "RECOMMENDATION PROCESSING COMPLETED: sourceEventId={}, durationMs={}",
                sourceEventId,
                totalDurationMs
        );
    }
}
