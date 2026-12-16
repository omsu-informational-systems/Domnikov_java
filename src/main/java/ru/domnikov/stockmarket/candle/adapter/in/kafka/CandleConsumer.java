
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

    @KafkaListener(
            id = "candleListener",
            topics = "${app.candle-topic}",
            autoStartup = "false"
    )
    public void consume(String message) {

        CandleEvent event;

        // 1. Преобразуем JSON в DTO
        try {
            event = jsonMapper.readValue(message, CandleEvent.class);
            log.info(
                    "CANDLE RECEIVED: eventId={}, sequenceNumber={}, occurredAt={}, receivedAt={}",
                    event.eventId(),
                    event.payload() != null ? event.payload().sequenceNumber() : null,
                    event.occurredAt(),
                    java.time.Instant.now()
            );
        } catch (JacksonException exception) {
            log.error("Invalid candle JSON: {}", exception.getMessage());
            return;
        }

        // 2. Проверяем общую структуру события
        if (!validate(event)) {
            log.warn(
                    "Invalid candle event. eventId={}, payload={}",
                    event != null ? event.eventId() : null,
                    event != null ? event.payload() : null
            );
            return;
        }

        // 3. Проверяем тип события
        if (!"market.candle.closed".equals(event.eventType())) {
            log.warn("Unknown event type: {}", event.eventType());
            return;
        }

        // 4. Получаем payload
        CandlePayload payload = event.payload();

        // 5. Преобразуем DTO в доменную модель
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

        // 6. Передаём свечу в application-слой
        candleService.process(
                candle,
                event.eventId(),
                event.correlationId()
        );
    }

    private boolean validate(CandleEvent event) {
        if (event == null) {
            log.warn("Invalid event: event is null");
            return false;
        }

        if (isBlank(event.eventId())) return invalid("eventId");
        if (isBlank(event.eventType())) return invalid("eventType");
        if (isBlank(event.schemaVersion())) return invalid("schemaVersion");
        if (event.occurredAt() == null) return invalid("occurredAt");
        if (isBlank(event.correlationId())) return invalid("correlationId");

        if (isBlank(event.producer())) return invalid("producer");
        if (event.payload() == null) return invalid("payload");

        CandlePayload payload = event.payload();

        if (isBlank(payload.runId())) return invalid("payload.runId");
        if (isBlank(payload.groupId())) return invalid("payload.groupId");
        if (payload.instrument() == null) return invalid("payload.instrument");
        if (isBlank(payload.instrument().ticker())) return invalid("payload.instrument.ticker");
        if (isBlank(payload.timeframe())) return invalid("payload.timeframe");
        if (payload.candleTime() == null) return invalid("payload.candleTime");
        if (payload.tradingDate() == null) return invalid("payload.tradingDate");
        if (isBlank(payload.sessionPhase())) return invalid("payload.sessionPhase");
        if (payload.open() == null) return invalid("payload.open");
        if (payload.high() == null) return invalid("payload.high");
        if (payload.low() == null) return invalid("payload.low");
        if (payload.close() == null) return invalid("payload.close");
        if (payload.volume() == null) return invalid("payload.volume");
        if (payload.sequenceNumber() == null) return invalid("payload.sequenceNumber");
        if (payload.isWarmup() == null) return invalid("payload.isWarmup");

        if (payload.high().compareTo(payload.low()) < 0
                || payload.high().compareTo(payload.open()) < 0
                || payload.high().compareTo(payload.close()) < 0
                || payload.low().compareTo(payload.open()) > 0
                || payload.low().compareTo(payload.close()) > 0
                || payload.volume() < 0) {
            return invalid("payload.priceOrVolumeConstraints");
        }

        return true;
    }

    private boolean invalid(String field) {
        log.warn("Invalid candle event: field={}", field);
        return false;
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
