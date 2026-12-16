package ru.domnikov.stockmarket;

import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;
import ru.domnikov.stockmarket.registration.adapter.out.kafka.RegistrationProducer;

@SpringBootApplication
@EnableScheduling
public class StockMarketApplication {

    public static void main(String[] args) {
        SpringApplication.run(StockMarketApplication.class, args);
    }

    @Bean
    @ConditionalOnProperty(
            name = "app.registration.enabled",
            havingValue = "true",
            matchIfMissing = true
    )
    public ApplicationRunner registrationRunner(
            RegistrationProducer registrationProducer
    ) {
        return args -> registrationProducer.sendRegistrationRequest();
    }
}
