package com.booking.orderservice.producer;

import com.booking.commonservice.record.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Slf4j
@Service
public class OrderProducer {

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${spring.kafka.topic.name}")
    private String topicName;

    public void publishEvent(OrderEvent orderEvent) {
        if (orderEvent.getRequestId() == null || orderEvent.getRequestId().isBlank()) {
            orderEvent.setRequestId(UUID.randomUUID().toString());
        }
        kafkaTemplate.send(topicName, orderEvent);
        log.info("->Producer: Sent order event {}", orderEvent);
    }
}
