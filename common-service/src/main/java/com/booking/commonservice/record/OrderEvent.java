package com.booking.commonservice.record;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {
    private String requestId;
    private String orderId;
    private String productName;
    private int quantity;
    private Double price;
}
