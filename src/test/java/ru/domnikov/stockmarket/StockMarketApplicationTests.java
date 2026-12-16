package ru.domnikov.stockmarket;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
        "KAFKA_USERNAME=test-user",
        "KAFKA_PASSWORD=test-password",
        "KAFKA_GROUP_ID=test-group",
        "STUDENT_ID=test-student",
        "STRATEGY_ID=test-strategy",
        "SERVICE_NAME=test-service",
        "CANDLE_TOPIC=test-candles",
        "APP_PLATFORM_ACCOUNT_NAME=Test",
        "APP_PLATFORM_STUDY_GROUP_ID=Test",
        "APP_PLATFORM_STRATEGY_NAME=Test",
        "app.registration.enabled=false",

        "spring.kafka.listener.auto-startup=false"
})
class StockMarketApplicationTests {


	@Test
	void contextLoads() {
	}

}
