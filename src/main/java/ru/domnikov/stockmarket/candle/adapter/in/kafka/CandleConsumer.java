
package ru.domnikov.stockmarket.candle.adapter.in.kafka;

import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.AbstractConsumerSeekAware;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Component
@RequiredArgsConstructor
public class CandleConsumer extends AbstractConsumerSeekAware {

    private final JsonMapper jsonMapper;
    private final CandleService candleService;

    private final AtomicLong processedCandles = new AtomicLong();
    private final AtomicLong invalidMessages = new AtomicLong();

    private final Set<TopicPartition> skippedPartitions = ConcurrentHashMap.newKeySet();

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
                                     ConsumerSeekCallback callback) {
        super.onPartitionsAssigned(assignments, callback);

        assignments.keySet().stream()
                .filter(skippedPartitions::add)
                .forEach(partition -> {
                    log.info("SKIP OLD CANDLES: partition={}", partition);
                    callback.seekToEnd(partition.topic(), partition.partition());
                });
    }

    @KafkaListener(
            id = "candleListener",
            groupId = "${spring.kafka.consumer.group-id}",
            topics = "${app.candle-topic}",
            autoStartup = "false"
    )
    public void consume(String message) {

        long startedAt = System.nanoTime();
        Instant receivedAt = Instant.now();

        // 1. Десериализация JSON
        final CandleEvent event;

        try {
            event = jsonMapper.readValue(message, CandleEvent.class);
        } catch (JacksonException exception) {
            log.error(
                    "INVALID CANDLE JSON: error={}",
                    exception.getMessage()
            );

            invalidMessages.incrementAndGet();
            return;
        }

        // 2. Проверка события
        if (event == null) {
            invalid("event is null");
            return;
        }

        if (!validate(event)) {
            return;
        }

        // 3. Проверка типа события
        if (!"market.candle.closed".equals(event.eventType())) {
            invalid(
                    "unsupported eventType=" + event.eventType()
            );
            return;
        }

        CandlePayload payload = event.payload();

        // 4. Информация о задержке доставки
        long ageMs = Duration.between(
                event.occurredAt(),
                receivedAt
        ).toMillis();

        log.info(
                "CANDLE RECEIVED: eventId={}, ticker={}, runId={}, " +
                        "sequenceNumber={}, occurredAt={}, receivedAt={}, ageMs={}",
                event.eventId(),
                payload.instrument().ticker(),
                payload.runId(),
                payload.sequenceNumber(),
                event.occurredAt(),
                receivedAt,
                ageMs
        );

        // 5. Создание доменной свечи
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

        // 6. Передача свечи бизнес-логике
        // Исключения намеренно не перехватываем:
        // Kafka должна знать, что обработка завершилась ошибкой.
        candleService.process(
                candle,
                event.eventId(),
                event.correlationId()
        );

        // 7. Логирование успешной обработки
        long processed = processedCandles.incrementAndGet();

        long durationMs =
                (System.nanoTime() - startedAt) / 1_000_000;

        log.info(
                "CANDLE CONSUMED: eventId={}, ticker={}, " +
                        "sequenceNumber={}, processed={}, ageMs={}, durationMs={}",
                event.eventId(),
                payload.instrument().ticker(),
                payload.sequenceNumber(),
                processed,
                ageMs,
                durationMs
        );
    }

    private boolean validate(CandleEvent event) {

        if (isBlank(event.eventId())) {
            return invalid("eventId");
        }

        if (isBlank(event.eventType())) {
            return invalid("eventType");
        }

        if (isBlank(event.schemaVersion())) {
            return invalid("schemaVersion");
        }

        if (event.occurredAt() == null) {
            return invalid("occurredAt");
        }

        if (isBlank(event.correlationId())) {
            return invalid("correlationId");
        }

        if (isBlank(event.producer())) {
            return invalid("producer");
        }

        CandlePayload payload = event.payload();

        if (payload == null) {
            return invalid("payload");
        }

        if (isBlank(payload.runId())) {
            return invalid("payload.runId");
        }

        if (isBlank(payload.groupId())) {
            return invalid("payload.groupId");
        }

        if (payload.instrument() == null) {
            return invalid("payload.instrument");
        }

        if (isBlank(payload.instrument().ticker())) {
            return invalid("payload.instrument.ticker");
        }

        if (isBlank(payload.timeframe())) {
            return invalid("payload.timeframe");
        }

        if (payload.candleTime() == null) {
            return invalid("payload.candleTime");
        }

        if (payload.tradingDate() == null) {
            return invalid("payload.tradingDate");
        }

        if (isBlank(payload.sessionPhase())) {
            return invalid("payload.sessionPhase");
        }

        if (payload.open() == null) {
            return invalid("payload.open");
        }

        if (payload.high() == null) {
            return invalid("payload.high");
        }

        if (payload.low() == null) {
            return invalid("payload.low");
        }

        if (payload.close() == null) {
            return invalid("payload.close");
        }

        if (payload.volume() == null) {
            return invalid("payload.volume");
        }

        if (payload.sequenceNumber() == null) {
            return invalid("payload.sequenceNumber");
        }

        if (payload.isWarmup() == null) {
            return invalid("payload.isWarmup");
        }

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
        long count = invalidMessages.incrementAndGet();

        log.warn(
                "INVALID CANDLE EVENT: field={}, invalidCount={}",
                field,
                count
        );

        return false;
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
