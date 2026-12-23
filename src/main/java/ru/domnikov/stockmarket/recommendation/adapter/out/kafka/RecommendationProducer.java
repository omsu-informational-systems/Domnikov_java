
package ru.domnikov.stockmarket.recommendation.adapter.out.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import ru.domnikov.stockmarket.candle.domain.Candle;
import ru.domnikov.stockmarket.recommendation.application.port.out.RecommendationPublisher;
import ru.domnikov.stockmarket.recommendation.adapter.out.kafka.dto.RecommendationEvent;
import ru.domnikov.stockmarket.recommendation.adapter.out.kafka.dto.RecommendationPayload;
import ru.domnikov.stockmarket.recommendation.domain.Recommendation;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

@Slf4j
@Component
@RequiredArgsConstructor
public class RecommendationProducer implements RecommendationPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;

    @Value("${app.recommendation.topic}")
    private String topic;

    @Value("${app.registration.secret-key}")
    private String secretKey;

    @Value("${app.registration.strategy-id}")
    private String strategyId;

    @Value("${app.registration.account-id}")
    private String accountId;

    @Value("${app.registration.group-id}")
    private String groupId;

    @Value("${app.registration.service-name}")
    private String serviceName;

    @Override
    public void publish(
            Recommendation recommendation,
            Candle candle,
            String sourceEventId,
            String correlationId,
            long processingTimeMs
    ) {

        String recommendationId = UUID.nameUUIDFromBytes(
                (sourceEventId + ":" + strategyId + ":" + accountId)
                        .getBytes(StandardCharsets.UTF_8)
        ).toString();

        RecommendationPayload payload = new RecommendationPayload(
                recommendationId,
                sourceEventId,
                candle.runId(),
                secretKey,
                strategyId,
                accountId,
                groupId,
                candle.ticker(),
                candle.sequenceNumber(),
                recommendation.signal().name(),
                recommendation.confidence(),
                recommendation.suggestedQuantity(),
                recommendation.dataQuality(),
                recommendation.reason(),
                processingTimeMs,
                Map.of()
        );

        RecommendationEvent event = new RecommendationEvent(
                UUID.randomUUID().toString(),
                "strategy.recommendation.created",
                "1.0",
                Instant.now(),
                correlationId,
                sourceEventId,
                serviceName,
                payload
        );

        try {
            String message = jsonMapper.writeValueAsString(event);

            try {
                long sendStartedAt = System.nanoTime();

                var result = kafkaTemplate.send(topic, sourceEventId, message).get();

                long sendDurationMs =
                        (System.nanoTime() - sendStartedAt) / 1_000_000;

                log.info(
                        "KAFKA SEND COMPLETED: sourceEventId={}, durationMs={}, partition={}, offset={}",
                        sourceEventId,
                        sendDurationMs,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset()
                );

                log.info(
                        "Recommendation sent: topic={}, offset={}, sourceEventId={}",
                        topic,
                        result.getRecordMetadata().offset(),
                        sourceEventId
                );

            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Recommendation sending interrupted", exception);

            } catch (ExecutionException exception) {
                throw new IllegalStateException("Failed to send recommendation", exception);
            }

        }  catch (JacksonException exception) {
        throw new IllegalStateException(
                "Failed to serialize recommendation: sourceEventId=" + sourceEventId,
                exception
        );
    }
    }

}
