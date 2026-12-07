package com.booking.orderservice.controller;

import com.booking.orderservice.producer.OrderProducer;
import com.booking.commonservice.record.OrderEvent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/order")
public class OrderController {

    @Autowired
    private OrderProducer producer;

    @PostMapping("/publish")
    public ResponseEntity<String> publishEvent(@RequestBody OrderEvent orderEvent) {
        producer.publishEvent(orderEvent);
        return new ResponseEntity<>("Order published Successfully.", HttpStatus.OK);
    }
}
