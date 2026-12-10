package ru.domnikov.stockmarket.recommendation.adapter.out.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;
import ru.domnikov.stockmarket.recommendation.adapter.out.kafka.dto.RecommendationEvent;

@Slf4j
@Component
@RequiredArgsConstructor
public class RecommendationProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;

    @Value("${app.recommendation.topic}")
    private String topic;

    public void send(RecommendationEvent event) throws JacksonException {
        String message = jsonMapper.writeValueAsString(event);

        kafkaTemplate.send(topic, event.eventId(), message)
                .whenComplete((result, exception) -> {
                    if (exception != null) {
                        log.error(
                                "Failed to send recommendation: eventId={}",
                                event.eventId(),
                                exception
                        );
                        return;
                    }

                    log.info(
                            "Recommendation successfully sent: topic={}, eventId={}, offset={}",
                            topic,
                            event.eventId(),
                            result.getRecordMetadata().offset()
                    );
                });
    }
}
