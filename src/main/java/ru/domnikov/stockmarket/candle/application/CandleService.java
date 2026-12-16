
package ru.domnikov.stockmarket.candle.application;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import ru.domnikov.stockmarket.candle.domain.Candle;
import ru.domnikov.stockmarket.recommendation.application.RecommendationService;

@Slf4j
@Service
@RequiredArgsConstructor
public class CandleService {

    private final RecommendationService recommendationService;

    public void process(
            Candle candle,
            String sourceEventId,
            String correlationId
    ) {

        log.info(
                "Processing candle: ticker={}, runId={}, sequenceNumber={}, close={}, sourceEventId={}",
                candle.ticker(),
                candle.runId(),
                candle.sequenceNumber(),
                candle.close(),
                sourceEventId
        );

        recommendationService.createAndPublishHold(
                candle,
                sourceEventId,
                correlationId
        );
    }
}
