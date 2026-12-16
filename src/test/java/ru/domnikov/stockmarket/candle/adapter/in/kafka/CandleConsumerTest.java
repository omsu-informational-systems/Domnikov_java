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

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.*;
import java.io.IOException;
import java.nio.charset.StandardCharsets;


@ExtendWith(MockitoExtension.class)
class CandleConsumerTest {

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

    @Test
    void shouldDeserializeAndProcessValidCandle() {
        // Arrange
        String message = validMessage();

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
    void shouldSkipMessageWithMissingRequiredField() {
        // sequenceNumber отсутствует в payload.
        String message = validMessage()
                .replace("\"sequenceNumber\": 42,", "");

        // Act
        assertDoesNotThrow(() -> candleConsumer.consume(message));

        // Assert
        verifyNoInteractions(candleService);
    }

    @Test
    void shouldSkipMessageWithUnknownEventType() {
        // Arrange
        String message = validMessage()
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
    void shouldSkipCandleWithInvalidOhlcPrices() {
        // high меньше open — свеча некорректна.
        String message = validMessage()
                .replace("\"high\": 105.00", "\"high\": 95.00");

        // Act
        candleConsumer.consume(message);

        // Assert
        verifyNoInteractions(candleService);
    }

    @Test
    void shouldContinueProcessingAfterMalformedMessage() {
        // Сначала приходит некорректное сообщение.
        assertDoesNotThrow(() ->
                candleConsumer.consume("{ invalid json")
        );

        // Затем приходит корректное сообщение.
        candleConsumer.consume(validMessage());

        // Сервис должен обработать только корректное сообщение.
        verify(candleService, times(1)).process(
                any(Candle.class),
                eq("event-123"),
                eq("correlation-123")
        );
    }

    private String validMessage() {
        return """
                {
                  "eventId": "event-123",
                  "eventType": "market.candle.closed",
                  "schemaVersion": "1.0",
                  "occurredAt": "2026-12-01T10:00:01Z",
                  "correlationId": "correlation-123",
                  "causationId": "causation-123",
                  "producer": "market-data-service",
                  "payload": {
                    "runId": "run-123",
                    "groupId": "market-group",
                    "instrument": {
                      "ticker": "SBER",
                      "figi": "BBG004730N88",
                      "currency": "RUB",
                      "lotSize": 10
                    },
                    "timeframe": "1m",
                    "sequenceNumber": 42,
                    "candleTime": "2026-12-01T10:00:00Z",
                    "tradingDate": "2026-12-01",
                    "sessionPhase": "REGULAR",
                    "open": 100.50,
                    "high": 105.00,
                    "low": 99.00,
                    "close": 103.25,
                    "volume": 1500,
                    "isWarmup": false
                  }
                }
                """;
    }
}
