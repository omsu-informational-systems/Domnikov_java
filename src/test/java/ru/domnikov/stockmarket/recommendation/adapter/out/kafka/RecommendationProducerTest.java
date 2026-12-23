
package ru.domnikov.stockmarket.recommendation.adapter.out.kafka;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import ru.domnikov.stockmarket.candle.domain.Candle;
import ru.domnikov.stockmarket.recommendation.adapter.out.kafka.dto.RecommendationEvent;
import ru.domnikov.stockmarket.recommendation.domain.Recommendation;
import ru.domnikov.stockmarket.recommendation.domain.RecommendationSignal;

import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RecommendationProducerTest {

    private KafkaTemplate<String, String> kafkaTemplate;
    private JsonMapper jsonMapper;
    private RecommendationProducer producer;

    private Candle candle;
    private Recommendation recommendation;

    private static final String TOPIC =
            "strategy.recommendation.created";

    private static final String SOURCE_EVENT_ID =
            "candle-event-123";

    private static final String CORRELATION_ID =
            "correlation-123";

    @BeforeEach
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);
        jsonMapper = JsonMapper.builder().build();

        producer = new RecommendationProducer(kafkaTemplate, jsonMapper);

        ReflectionTestUtils.setField(producer, "topic", TOPIC);
        ReflectionTestUtils.setField(producer, "secretKey", "test-secret");
        ReflectionTestUtils.setField(producer, "strategyId", "test-strategy");
        ReflectionTestUtils.setField(producer, "accountId", "test-account");
        ReflectionTestUtils.setField(producer, "groupId", "test-group");
        ReflectionTestUtils.setField(producer, "serviceName", "test-service");

        candle = new Candle(
                "run-123",
                "test-group",
                "SBER",
                "1m",
                15L,
                Instant.parse("2026-12-16T10:00:00Z"),
                LocalDate.of(2026, 12, 16),
                "REGULAR",
                new BigDecimal("100.00"),
                new BigDecimal("105.00"),
                new BigDecimal("99.00"),
                new BigDecimal("103.00"),
                1000L,
                false
        );

        recommendation = new Recommendation(
                RecommendationSignal.HOLD,
                0.0,
                0,
                "OK",
                "Strategy has no trading signal yet."
        );

        RecordMetadata metadata = mock(RecordMetadata.class);
        when(metadata.offset()).thenReturn(42L);

        SendResult<String, String> sendResult = mock(SendResult.class);
        when(sendResult.getRecordMetadata()).thenReturn(metadata);

        when(kafkaTemplate.send(
                eq(TOPIC),
                eq(SOURCE_EVENT_ID),
                anyString()
        )).thenReturn(CompletableFuture.completedFuture(sendResult));
    }

    @Test
    void shouldPublishCorrectHoldRecommendation() throws Exception {

        producer.publish(
                recommendation,
                candle,
                SOURCE_EVENT_ID,
                CORRELATION_ID,
                12L
        );

        var captor =
                org.mockito.ArgumentCaptor.forClass(String.class);

        verify(kafkaTemplate, times(1)).send(
                eq(TOPIC),
                eq(SOURCE_EVENT_ID),
                captor.capture()
        );

        RecommendationEvent event = jsonMapper.readValue(
                captor.getValue(),
                RecommendationEvent.class
        );

        assertNotNull(event.eventId());
        assertEquals(
                "strategy.recommendation.created",
                event.eventType()
        );
        assertEquals("1.0", event.schemaVersion());
        assertNotNull(event.occurredAt());
        assertEquals(CORRELATION_ID, event.correlationId());
        assertEquals(SOURCE_EVENT_ID, event.causationId());
        assertEquals("test-service", event.producer());

        var payload = event.payload();

        assertNotNull(payload);

        assertEquals(
                UUID.nameUUIDFromBytes(
                        (SOURCE_EVENT_ID + ":test-strategy:test-account")
                                .getBytes(StandardCharsets.UTF_8)
                ).toString(),
                payload.recommendationId()
        );

        assertEquals(SOURCE_EVENT_ID, payload.sourceEventId());
        assertEquals("run-123", payload.runId());
        assertEquals("test-secret", payload.secretKey());
        assertEquals("test-strategy", payload.strategyId());
        assertEquals("test-account", payload.accountId());
        assertEquals("test-group", payload.groupId());

        assertEquals("SBER", payload.instrument());
        assertEquals(15L, payload.sequenceNumber());

        assertEquals("HOLD", payload.signal());
        assertEquals(0.0, payload.confidence());
        assertEquals(0, payload.suggestedQuantity());

        assertEquals("OK", payload.dataQuality());
        assertEquals(
                "Strategy has no trading signal yet.",
                payload.reason()
        );

        assertEquals(12L, payload.processingTimeMs());
        assertNotNull(payload.metadata());
        assertTrue(payload.metadata().isEmpty());
    }

    @Test
    void shouldThrowExceptionWhenKafkaSendFails() {
        String sourceEventId = "event-123";

        CompletableFuture<SendResult<String, String>> failedFuture =
                CompletableFuture.failedFuture(
                        new RuntimeException("Kafka is unavailable")
                );

        when(kafkaTemplate.send(
                eq(TOPIC),
                eq(sourceEventId),
                anyString()
        )).thenReturn(failedFuture);

        IllegalStateException exception = assertThrows(
                IllegalStateException.class,
                () -> producer.publish(
                        recommendation,
                        candle,
                        sourceEventId,
                        CORRELATION_ID,
                        12L
                )
        );

        assertEquals(
                "Failed to send recommendation",
                exception.getMessage()
        );

        assertInstanceOf(
                ExecutionException.class,
                exception.getCause()
        );

        assertEquals(
                "Kafka is unavailable",
                exception.getCause().getCause().getMessage()
        );

        verify(kafkaTemplate, times(1)).send(
                eq(TOPIC),
                eq(sourceEventId),
                anyString()
        );
    }

    @Test
    void shouldRestoreInterruptFlagWhenSendingIsInterrupted() {
        String sourceEventId = "event-123";

        // Обычный незавершённый CompletableFuture.
        CompletableFuture<SendResult<String, String>> sendFuture =
                new CompletableFuture<>();

        when(kafkaTemplate.send(
                eq(TOPIC),
                eq(sourceEventId),
                anyString()
        )).thenReturn(sendFuture);

        try {
            // Прерываем текущий поток до ожидания результата Kafka.
            Thread.currentThread().interrupt();

            IllegalStateException exception = assertThrows(
                    IllegalStateException.class,
                    () -> producer.publish(
                            recommendation,
                            candle,
                            sourceEventId,
                            CORRELATION_ID,
                            12L
                    )
            );

            assertEquals(
                    "Recommendation sending interrupted",
                    exception.getMessage()
            );

            assertInstanceOf(
                    InterruptedException.class,
                    exception.getCause()
            );

            // Producer должен восстановить флаг прерывания.
            assertTrue(Thread.currentThread().isInterrupted());

        } finally {
            // Обязательно очищаем флаг после теста.
            Thread.interrupted();
        }

        verify(kafkaTemplate, times(1)).send(
                eq(TOPIC),
                eq(sourceEventId),
                anyString()
        );
    }
}

