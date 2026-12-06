package com.booking.kafkaidempotency;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class KafkaIdempotencyApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaIdempotencyApplication.class, args);
    }

}
