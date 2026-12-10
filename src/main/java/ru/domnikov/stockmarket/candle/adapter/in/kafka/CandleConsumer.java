package ru.domnikov.stockmarket.candle.adapter.in.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.domnikov.stockmarket.candle.adapter.in.kafka.dto.CandleEvent;
import ru.domnikov.stockmarket.candle.adapter.in.kafka.dto.CandlePayload;
import ru.domnikov.stockmarket.candle.application.CandleService;
import ru.domnikov.stockmarket.candle.domain.Candle;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class CandleConsumer {

    private final JsonMapper jsonMapper;
    private final CandleService candleService;

    @KafkaListener(topics = "${app.candle-topic}")
    public void consume(String message) throws JacksonException {

        CandleEvent event = jsonMapper.readValue(
                message,
                CandleEvent.class
        );

        if (!"market.candle.closed".equals(event.eventType())) {
            log.warn("Unknown event type: {}", event.eventType());
            return;
        }

        CandlePayload payload = event.payload();

        Candle candle = new Candle(
                payload.runId(),
                payload.groupId(),
                payload.instrument().ticker(),
                payload.timeframe(),
                payload.sequenceNumber(),
                payload.candleTime(),
                payload.tradingDate(),
                payload.sessionPhase(),
                payload.open(),
                payload.high(),
                payload.low(),
                payload.close(),
                payload.volume(),
                payload.isWarmup()
        );

        candleService.process(
                candle,
                event.eventId(),
                event.correlationId()
        );
    }
}