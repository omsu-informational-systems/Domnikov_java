
package ru.domnikov.stockmarket.recommendation.application;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import ru.domnikov.stockmarket.candle.domain.Candle;
import ru.domnikov.stockmarket.registration.application.RegistrationState;
import ru.domnikov.stockmarket.recommendation.application.port.out.RecommendationPublisher;
import ru.domnikov.stockmarket.recommendation.domain.Recommendation;
import ru.domnikov.stockmarket.recommendation.domain.RecommendationSignal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RecommendationServiceTest {

    @Mock
    private RecommendationPublisher recommendationPublisher;

    @Mock
    private RegistrationState registrationState;

    @Mock
    private Candle candle;

    private RecommendationService recommendationService;

    @BeforeEach
    void setUp() {
        recommendationService = new RecommendationService(
                recommendationPublisher,
                registrationState
        );
    }

    @Test
    void shouldCreateAndPublishHoldRecommendationWhenRegistered() {
        // Arrange
        when(registrationState.isRegistered()).thenReturn(true);

        String sourceEventId = "event-123";
        String correlationId = "correlation-123";

        // Act
        recommendationService.createAndPublishHold(
                candle,
                sourceEventId,
                correlationId
        );

        // Assert
        ArgumentCaptor<Recommendation> recommendationCaptor =
                ArgumentCaptor.forClass(Recommendation.class);

        ArgumentCaptor<Long> processingTimeCaptor =
                ArgumentCaptor.forClass(Long.class);

        verify(recommendationPublisher).publish(
                recommendationCaptor.capture(),
                same(candle),
                eq(sourceEventId),
                eq(correlationId),
                processingTimeCaptor.capture()
        );

        Recommendation recommendation = recommendationCaptor.getValue();

        assertEquals(RecommendationSignal.HOLD, recommendation.signal());
        assertEquals(0.0, recommendation.confidence());
        assertEquals(0, recommendation.suggestedQuantity());
        assertEquals("OK", recommendation.dataQuality());
        assertEquals(
                "Strategy has no trading signal yet.",
                recommendation.reason()
        );

        assertTrue(
                processingTimeCaptor.getValue() >= 0,
                "Processing time must not be negative"
        );
    }

    @Test
    void shouldNotPublishRecommendationWhenNotRegistered() {
        // Arrange
        when(registrationState.isRegistered()).thenReturn(false);

        // Act
        recommendationService.createAndPublishHold(
                candle,
                "event-123",
                "correlation-123"
        );

        // Assert
        verify(recommendationPublisher, never()).publish(
                eq(null),
                eq(candle),
                eq("event-123"),
                eq("correlation-123"),
                anyLong()
        );

        verifyNoInteractions(recommendationPublisher);
    }
}
