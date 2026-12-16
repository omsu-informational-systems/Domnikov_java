
package ru.domnikov.stockmarket.recommendation;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import ru.domnikov.stockmarket.candle.domain.Candle;
import ru.domnikov.stockmarket.candle.application.CandleService;
import ru.domnikov.stockmarket.registration.application.RegistrationState;
import ru.domnikov.stockmarket.recommendation.application.RecommendationService;
import ru.domnikov.stockmarket.recommendation.adapter.out.kafka.RecommendationProducer;
import ru.domnikov.stockmarket.recommendation.adapter.out.kafka.dto.RecommendationEvent;


import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class CandleToRecommendationTest {

    private KafkaTemplate<String, String> kafkaTemplate;
    private CandleService candleService;

    private static final String TOPIC = "strategy.recommendation.created";
    private static final String SOURCE_EVENT_ID = "candle-event-123";
    private static final String CORRELATION_ID = "correlation-123";

    @BeforeEach
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);

        JsonMapper jsonMapper = JsonMapper.builder()
                .findAndAddModules()
                .build();

        // Реальное состояние регистрации
        RegistrationState registrationState = new RegistrationState();
        registrationState.markRegistered();

        // Реальный Producer
        RecommendationProducer producer =
                new RecommendationProducer(kafkaTemplate, jsonMapper);

        ReflectionTestUtils.setField(producer, "topic", TOPIC);
        ReflectionTestUtils.setField(producer, "secretKey", "test-secret");
        ReflectionTestUtils.setField(producer, "strategyId", "test-strategy");
        ReflectionTestUtils.setField(producer, "accountId", "test-account");
        ReflectionTestUtils.setField(producer, "groupId", "test-group");
        ReflectionTestUtils.setField(producer, "serviceName", "test-service");

        // Подготавливаем успешный ответ Kafka
        RecordMetadata metadata = mock(RecordMetadata.class);
        when(metadata.offset()).thenReturn(42L);

        SendResult<String, String> sendResult = mock(SendResult.class);
        when(sendResult.getRecordMetadata()).thenReturn(metadata);

        when(kafkaTemplate.send(
                eq(TOPIC),
                eq(SOURCE_EVENT_ID),
                anyString()
        )).thenReturn(CompletableFuture.completedFuture(sendResult));

        // Реальные RecommendationService и CandleService
        RecommendationService recommendationService =
                new RecommendationService(producer, registrationState);

        candleService = new CandleService(recommendationService);
    }

    @Test
    void shouldConvertCandleAndPublishExactlyOneHoldRecommendation()
            throws Exception {

        Candle candle = new Candle(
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

        // Запускаем обработку свечи
        candleService.process(
                candle,
                SOURCE_EVENT_ID,
                CORRELATION_ID
        );

        // Проверяем ровно одну отправку
        var captor =
                org.mockito.ArgumentCaptor.forClass(String.class);

        verify(kafkaTemplate, times(1)).send(
                eq(TOPIC),
                eq(SOURCE_EVENT_ID),
                captor.capture()
        );

        // Проверяем фактически отправленный JSON
        JsonMapper jsonMapper = JsonMapper.builder()
                .findAndAddModules()
                .build();

        RecommendationEvent event = jsonMapper.readValue(
                captor.getValue(),
                RecommendationEvent.class
        );

        assertNotNull(event.eventId());
        assertEquals(
                "strategy.recommendation.created",
                event.eventType()
        );
        assertEquals(CORRELATION_ID, event.correlationId());
        assertEquals(SOURCE_EVENT_ID, event.causationId());

        var payload = event.payload();

        assertNotNull(payload);
        assertEquals(SOURCE_EVENT_ID, payload.sourceEventId());
        assertEquals("run-123", payload.runId());
        assertEquals("SBER", payload.instrument());
        assertEquals(15L, payload.sequenceNumber());

        assertEquals("HOLD", payload.signal());
        assertEquals(0.0, payload.confidence());
        assertEquals(0, payload.suggestedQuantity());

        assertEquals("OK", payload.dataQuality());
        assertNotNull(payload.reason());
        assertTrue(payload.processingTimeMs() >= 0);
    }
}
