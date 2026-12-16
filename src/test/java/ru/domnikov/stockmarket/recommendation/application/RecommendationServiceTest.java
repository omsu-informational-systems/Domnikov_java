package ru.domnikov.stockmarket.recommendation.application;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import ru.domnikov.stockmarket.candle.domain.Candle;
import ru.domnikov.stockmarket.registration.application.RegistrationState;
import ru.domnikov.stockmarket.recommendation.application.port.out.RecommendationPublisher;
import ru.domnikov.stockmarket.recommendation.domain.Recommendation;
import ru.domnikov.stockmarket.recommendation.domain.RecommendationSignal;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RecommendationServiceTest {

    private RecommendationPublisher recommendationPublisher;
    private RegistrationState registrationState;
    private RecommendationService recommendationService;

    @BeforeEach
    void setUp() {
        recommendationPublisher = mock(RecommendationPublisher.class);

        registrationState = new RegistrationState();
        registrationState.markRegistered();

        recommendationService = new RecommendationService(
                recommendationPublisher,
                registrationState
        );
    }

    @Test
    void shouldCreateHoldRecommendationFromCandle() {

        // Arrange — подготавливаем входные данные

        Candle candle = new Candle(
                "run-123",
                "market",
                "SBER",
                "1m",
                51L,
                Instant.parse("2026-12-11T10:00:00Z"),
                LocalDate.of(2026, 12, 11),
                "MAIN_SESSION",
                new BigDecimal("250.00"),
                new BigDecimal("255.00"),
                new BigDecimal("248.00"),
                new BigDecimal("252.00"),
                1000,
                false
        );

        String sourceEventId = "candle-event-51";
        String correlationId = "correlation-123";

        // Act — выполняем обработку свечи

        recommendationService.createAndPublishHold(
                candle,
                sourceEventId,
                correlationId
        );

        // Assert — проверяем результат

        ArgumentCaptor<Recommendation> recommendationCaptor =
                ArgumentCaptor.forClass(Recommendation.class);

        ArgumentCaptor<Candle> candleCaptor =
                ArgumentCaptor.forClass(Candle.class);

        ArgumentCaptor<String> sourceEventIdCaptor =
                ArgumentCaptor.forClass(String.class);

        ArgumentCaptor<String> correlationIdCaptor =
                ArgumentCaptor.forClass(String.class);

        verify(recommendationPublisher, times(1)).publish(
                recommendationCaptor.capture(),
                candleCaptor.capture(),
                sourceEventIdCaptor.capture(),
                correlationIdCaptor.capture(),
                anyLong()
        );

        Recommendation recommendation = recommendationCaptor.getValue();

        assertEquals(RecommendationSignal.HOLD, recommendation.signal());
        assertEquals(0.0, recommendation.confidence());
        assertEquals(0, recommendation.suggestedQuantity());
        assertEquals("OK", recommendation.dataQuality());
        assertNotNull(recommendation.reason());
        assertFalse(recommendation.reason().isBlank());

        assertEquals(candle, candleCaptor.getValue());
        assertEquals(sourceEventId, sourceEventIdCaptor.getValue());
        assertEquals(correlationId, correlationIdCaptor.getValue());
    }
}
