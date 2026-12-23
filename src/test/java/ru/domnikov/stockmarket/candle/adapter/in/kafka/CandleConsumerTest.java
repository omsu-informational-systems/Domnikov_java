
package ru.domnikov.stockmarket.candle.adapter.in.kafka;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import ru.domnikov.stockmarket.candle.application.CandleService;
import ru.domnikov.stockmarket.candle.domain.Candle;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class CandleConsumerTest {

    @Mock
    private CandleService candleService;

    private CandleConsumer candleConsumer;

    @BeforeEach
    void setUp() {
        JsonMapper jsonMapper = JsonMapper.builder()
                .findAndAddModules()
                .build();

        candleConsumer = new CandleConsumer(jsonMapper, candleService);
    }

    private String readMessage() throws IOException {
        try (var inputStream = getClass()
                .getResourceAsStream("/messages/market-candle-closed.json")) {

            if (inputStream == null) {
                throw new IllegalStateException("Test JSON file not found");
            }

            return new String(
                    inputStream.readAllBytes(),
                    StandardCharsets.UTF_8
            );
        }
    }

    @Test
    void shouldDeserializeAndProcessValidCandle() throws IOException {
        // Arrange
        String message = readMessage();

        // Act
        candleConsumer.consume(message);

        // Assert
        ArgumentCaptor<Candle> candleCaptor =
                ArgumentCaptor.forClass(Candle.class);

        verify(candleService, times(1)).process(
                candleCaptor.capture(),
                eq("event-123"),
                eq("correlation-123")
        );

        Candle candle = candleCaptor.getValue();

        assertEquals("run-123", candle.runId());
        assertEquals("market-group", candle.groupId());
        assertEquals("SBER", candle.ticker());
        assertEquals("1m", candle.timeframe());
        assertEquals(42L, candle.sequenceNumber());

        assertEquals(
                Instant.parse("2026-12-01T10:00:00Z"),
                candle.candleTime()
        );

        assertEquals(
                LocalDate.parse("2026-12-01"),
                candle.tradingDate()
        );

        assertEquals("REGULAR", candle.sessionPhase());
        assertEquals(new BigDecimal("100.50"), candle.open());
        assertEquals(new BigDecimal("105.00"), candle.high());
        assertEquals(new BigDecimal("99.00"), candle.low());
        assertEquals(new BigDecimal("103.25"), candle.close());
        assertEquals(1500L, candle.volume());
        assertEquals(false, candle.isWarmup());
    }

    @Test
    void shouldSkipMalformedJson() {
        // Act
        assertDoesNotThrow(() ->
                candleConsumer.consume("{ invalid json")
        );

        // Assert
        verifyNoInteractions(candleService);
    }

    @Test
    void shouldSkipMessageWithMissingRequiredField() throws IOException {
        // Arrange
        String message = readMessage()
                .replace("\"sequenceNumber\": 42,", "");

        // Act
        assertDoesNotThrow(() -> candleConsumer.consume(message));

        // Assert
        verifyNoInteractions(candleService);
    }

    @Test
    void shouldSkipMessageWithUnknownEventType() throws IOException {
        // Arrange
        String message = readMessage()
                .replace(
                        "market.candle.closed",
                        "market.candle.unknown"
                );

        // Act
        candleConsumer.consume(message);

        // Assert
        verifyNoInteractions(candleService);
    }

    @Test
    void shouldSkipCandleWithInvalidOhlcPrices() throws IOException {
        // Arrange
        String message = readMessage()
                .replace("\"high\": 105.00", "\"high\": 95.00");

        // Act
        candleConsumer.consume(message);

        // Assert
        verifyNoInteractions(candleService);
    }

    @Test
    void shouldContinueProcessingAfterMalformedMessage() throws IOException {
        // Arrange
        String validMessage = readMessage();

        // Act
        assertDoesNotThrow(() ->
                candleConsumer.consume("{ invalid json")
        );

        candleConsumer.consume(validMessage);

        // Assert
        verify(candleService, times(1)).process(
                any(Candle.class),
                eq("event-123"),
                eq("correlation-123")
        );
    }
}
