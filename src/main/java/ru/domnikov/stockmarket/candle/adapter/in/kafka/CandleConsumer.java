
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
    public void consume(String message) {

        CandleEvent event;

        // 1. Преобразуем JSON в DTO
        try {
            event = jsonMapper.readValue(message, CandleEvent.class);
        } catch (JacksonException exception) {
            log.error("Invalid candle JSON: {}", exception.getMessage());
            return;
        }

        // 2. Проверяем общую структуру события
        if (!validate(event)) {
            log.warn("Invalid candle event. Message skipped.");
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
            return false;
        }

        // Проверка общей структуры события
        if (isBlank(event.eventId())
                || isBlank(event.eventType())
                || isBlank(event.schemaVersion())
                || event.occurredAt() == null
                || isBlank(event.correlationId())
                || isBlank(event.causationId())
                || isBlank(event.producer())
                || event.payload() == null) {
            return false;
        }

        CandlePayload payload = event.payload();

        // Проверка обязательных полей свечи
        if (isBlank(payload.runId())
                || isBlank(payload.groupId())
                || payload.instrument() == null
                || isBlank(payload.instrument().ticker())
                || isBlank(payload.timeframe())
                || payload.candleTime() == null
                || payload.tradingDate() == null
                || isBlank(payload.sessionPhase())
                || payload.open() == null
                || payload.high() == null
                || payload.low() == null
                || payload.close() == null
                || payload.volume() == null) {
            return false;
        }

        // Проверка корректности цен
        if (payload.high().compareTo(payload.low()) < 0
                || payload.high().compareTo(payload.open()) < 0
                || payload.high().compareTo(payload.close()) < 0
                || payload.low().compareTo(payload.open()) > 0
                || payload.low().compareTo(payload.close()) > 0
                || payload.volume() < 0
                || payload.sequenceNumber() == null
                || payload.isWarmup() == null) {
            return false;
        }

        return true;
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
