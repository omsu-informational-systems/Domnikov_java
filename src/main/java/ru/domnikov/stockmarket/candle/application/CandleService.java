package ru.domnikov.stockmarket.candle.application;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.domnikov.stockmarket.candle.domain.Candle;

@Slf4j
@Service
public class CandleService {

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
    }
}