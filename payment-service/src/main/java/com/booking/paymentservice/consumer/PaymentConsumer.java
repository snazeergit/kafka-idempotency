package com.booking.paymentservice.consumer;

import com.booking.commonservice.record.OrderEvent;
import com.booking.paymentservice.service.PaymentService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class PaymentConsumer {
    @Autowired
    private PaymentService paymentService;

    @KafkaListener(topics = "${spring.kafka.topic.name}", groupId = "ORDERS-GROUP")
    public void paymentConsumer(OrderEvent orderEvent, Acknowledgment acknowledgment) {
        log.info("->Consumer: Received order event {}", orderEvent);

        //Save Payment details, when duplicate requestId detected it throws exception as we configure the Unique Constraint on requestId on Payment.java
        try {
            paymentService.processPayment(orderEvent);
            log.info("Consumer: Payment processed");
        } catch (DataIntegrityViolationException e) {
            log.warn("Duplicate payment attempt detected for Order ID:{} skipping processing ", orderEvent.getOrderId());
            acknowledgment.acknowledge();
            return;
        }

        //Simulating Failure after payment, you can comment to run the application normally but you will feel the idempotency
        if (true) {
            throw new RuntimeException("Simulated processing error for Order ID: " + orderEvent.getOrderId());
        }

        //Manual Acknowledgement
        acknowledgment.acknowledge();
        log.info("Consumer: Acknowledged order event {}", orderEvent);
    }
}
