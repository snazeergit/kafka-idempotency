package com.booking.paymentservice.service;

import com.booking.paymentservice.entity.Payment;
import com.booking.commonservice.record.OrderEvent;
import com.booking.paymentservice.repository.PaymentRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
public class PaymentService {

    @Autowired
    private PaymentRepository paymentRepository;

    public void processPayment(OrderEvent orderEvent) {
        Payment payment = new Payment(null,
                orderEvent.getRequestId(),
                orderEvent.getOrderId(),
                orderEvent.getPrice() * orderEvent.getQuantity(),
                LocalDateTime.now());

        paymentRepository.save(payment);
    }

}
