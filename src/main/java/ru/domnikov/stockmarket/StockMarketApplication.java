package ru.domnikov.stockmarket;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.scheduling.annotation.EnableScheduling;
import ru.domnikov.stockmarket.registration.adapter.out.kafka.RegistrationProducer;
import ru.domnikov.stockmarket.registration.application.RegistrationState;

@SpringBootApplication
@EnableScheduling
public class StockMarketApplication {

    public static void main(String[] args) {
        SpringApplication.run(StockMarketApplication.class, args);
    }

    @Bean
    public ApplicationRunner registrationRunner(
            RegistrationProducer registrationProducer,
            RegistrationState registrationState,
            KafkaListenerEndpointRegistry registry,
            @Value("${app.registration.enabled:true}") boolean registrationEnabled
    ) {
        return args -> {
            if (registrationEnabled) {
                registrationProducer.sendRegistrationRequest();
                return;
            }

            // Уже зарегистрированы: запрос не шлём, сразу начинаем работу
            registrationState.markRegistered();

            var candleContainer = registry.getListenerContainer("candleListener");
            if (candleContainer != null && !candleContainer.isRunning()) {
                candleContainer.start();
            }
        };
    }
}
