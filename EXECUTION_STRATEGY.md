## Execution Strategy:
A producer publishes order events to a Kafka topic. A consumer subscribes to the topic and processes those events.
With manual acknowledgment enabled, the consumer must explicitly acknowledge the processed records. 
Kafka then commits the acknowledged offsets, allowing the consumer to resume from the correct position after a restart.
```
spring.kafka.listener.ack-mode=manual
```

If the consumer processes an order event but fails to acknowledge it, the record’s offset may remain uncommitted.
Spring Kafka’s `DefaultErrorHandler` catches that listener failure and retries the record, hence the consumer can receive the record again(10 times as Spring Kafka's DefaultErrorHandler's behavior), so it should handle duplicate processing safely.

Kafka does not automatically retry a record 10 times and then fail it. Retry and recovery behavior depends on the consumer framework and its configuration.

To demonstrate if Consumer fails before it send manual acknowledgement we are deliberately throwing an exception for `ORD_101`: `Simulated processing error for Order ID: ORD_101` at `PaymentConsumer.java:29`. 
The log confirms the retry limit:

```text
Backoff FixedBackOffExecution[interval=0, currentAttempts=10, maxAttempts=9] exhausted
```

Spring Kafka’s default error handler uses a zero-delay fixed backoff with **9 retries after the initial delivery**, for **10 total attempts**. That explains the rapid repeats roughly every half second: the interval is zero, and the time between attempts comes from processing and container overhead.

The records show `Payment processed` before the exception, so the database insert happens on each attempt, then the simulated exception prevents successful completion and acknowledgment. The record is sought back to offset `0` and redelivered. That’s why the same payment is inserted repeatedly.

So the 10 attempts come from Spring Kafka’s default error handler, while the repeated failure is triggered by the exception in the listener. Manual acknowledgment alone does not create this retry count.


```md
2026-12-07T08:58:32.076+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : ORDERS-GROUP: partitions assigned: [ORDER-TOPIC-0, ORDER-TOPIC-1, ORDER-TOPIC-2]
2026-12-07T08:58:49.698+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]
Hibernate: select next_val as id_val from payment_seq for update
Hibernate: update payment_seq set next_val= ? where next_val=?
Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:49.799+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:49.802+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 0 for partition ORDER-TOPIC-2
2026-12-07T08:58:49.802+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T08:58:50.204+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]

Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:50.209+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:50.209+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 0 for partition ORDER-TOPIC-2
2026-12-07T08:58:50.209+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T08:58:50.724+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]

Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:50.741+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:50.742+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 0 for partition ORDER-TOPIC-2
2026-12-07T08:58:50.742+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T08:58:51.237+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]

Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:51.243+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:51.243+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 0 for partition ORDER-TOPIC-2
2026-12-07T08:58:51.243+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T08:58:51.749+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]

Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:51.754+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:51.754+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 0 for partition ORDER-TOPIC-2
2026-12-07T08:58:51.754+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T08:58:52.261+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]

Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:52.267+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:52.268+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 0 for partition ORDER-TOPIC-2
2026-12-07T08:58:52.268+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T08:58:52.769+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]

Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:52.772+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:52.772+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 0 for partition ORDER-TOPIC-2
2026-12-07T08:58:52.772+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T08:58:53.278+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]

Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:53.282+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:53.282+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 0 for partition ORDER-TOPIC-2
2026-12-07T08:58:53.282+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T08:58:53.786+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]

Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:53.792+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:53.793+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 0 for partition ORDER-TOPIC-2
2026-12-07T08:58:53.793+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T08:58:54.303+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=ea9b66cf-2a62-469c-889e-afb459339a4d, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]

Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T08:58:54.312+05:30  INFO 4217 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T08:58:54.318+05:30 ERROR 4217 --- [payment-service] [ntainer#0-0-C-1] o.s.kafka.listener.DefaultErrorHandler   : Backoff FixedBackOffExecution[interval=0, currentAttempts=10, maxAttempts=9] exhausted for ORDER-TOPIC-2@0

org.springframework.kafka.listener.ListenerExecutionFailedException: Listener method 'public void com.booking.paymentservice.consumer.PaymentConsumer.paymentConsumer(com.booking.paymentservice.record.OrderEvent,org.springframework.kafka.support.Acknowledgment)' threw exception
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.decorateException(KafkaMessageListenerContainer.java:3458) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.doInvokeOnMessage(KafkaMessageListenerContainer.java:3329) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.invokeOnMessage(KafkaMessageListenerContainer.java:3292) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.doInvokeRecordListener(KafkaMessageListenerContainer.java:3202) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.doInvokeWithRecords(KafkaMessageListenerContainer.java:3014) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.invokeRecordListener(KafkaMessageListenerContainer.java:2900) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.invokeListener(KafkaMessageListenerContainer.java:2475) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.invokeIfHaveRecords(KafkaMessageListenerContainer.java:1691) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.pollAndInvoke(KafkaMessageListenerContainer.java:1593) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.run(KafkaMessageListenerContainer.java:1447) ~[spring-kafka-4.2.0.jar:4.2.0]
at java.base/java.util.concurrent.CompletableFuture$AsyncRun.run(CompletableFuture.java:1825) ~[na:na]
at java.base/java.lang.Thread.run(Thread.java:1474) ~[na:na]
Suppressed: org.springframework.kafka.listener.ListenerExecutionFailedException: Restored Stack Trace
at org.springframework.kafka.listener.adapter.MessagingMessageListenerAdapter.invokeHandler(MessagingMessageListenerAdapter.java:540) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.adapter.MessagingMessageListenerAdapter.invoke(MessagingMessageListenerAdapter.java:452) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.adapter.RecordMessagingMessageListenerAdapter.onMessage(RecordMessagingMessageListenerAdapter.java:80) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.adapter.RecordMessagingMessageListenerAdapter.onMessage(RecordMessagingMessageListenerAdapter.java:40) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.doInvokeOnMessage(KafkaMessageListenerContainer.java:3316) ~[spring-kafka-4.2.0.jar:4.2.0]

Caused by: java.lang.RuntimeException: Simulated processing error for Order ID: ORD_101

at com.booking.paymentservice.consumer.PaymentConsumer.paymentConsumer(PaymentConsumer.java:29) ~[classes/:na]
at java.base/jdk.internal.reflect.DirectMethodHandleAccessor.invoke(DirectMethodHandleAccessor.java:104) ~[na:na]
at java.base/java.lang.reflect.Method.invoke(Method.java:565) ~[na:na]
at org.springframework.messaging.handler.invocation.InvocableHandlerMethod.doInvoke(InvocableHandlerMethod.java:168) ~[spring-messaging-7.1.0.jar:7.1.0]
at org.springframework.kafka.listener.adapter.KotlinAwareInvocableHandlerMethod.doInvoke(KotlinAwareInvocableHandlerMethod.java:36) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.messaging.handler.invocation.InvocableHandlerMethod.invoke(InvocableHandlerMethod.java:119) ~[spring-messaging-7.1.0.jar:7.1.0]
at org.springframework.kafka.listener.adapter.HandlerAdapter.invoke(HandlerAdapter.java:68) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.adapter.MessagingMessageListenerAdapter.invokeHandler(MessagingMessageListenerAdapter.java:515) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.adapter.MessagingMessageListenerAdapter.invoke(MessagingMessageListenerAdapter.java:452) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.adapter.RecordMessagingMessageListenerAdapter.onMessage(RecordMessagingMessageListenerAdapter.java:80) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.adapter.RecordMessagingMessageListenerAdapter.onMessage(RecordMessagingMessageListenerAdapter.java:40) ~[spring-kafka-4.2.0.jar:4.2.0]
at org.springframework.kafka.listener.KafkaMessageListenerContainer$ListenerConsumer.doInvokeOnMessage(KafkaMessageListenerContainer.java:3316) ~[spring-kafka-4.2.0.jar:4.2.0]
... 10 common frames omitted
```

You can witness the same 10 retry attempts in DB, executed payment service 10 times due to a filure(Simulated processing error we created) before manual acknowledgement

```md
| payment_id | amount | created_at                 | order_id | request_id                           |
|------------|--------|----------------------------|----------|--------------------------------------|
| 1          | 400000 | 2026-12-06 20:35:08.847591 | ORD_100  | 4429aa33-18fe-486e-87af-8de677ab3ec9 |
| 2          | 200000 | 2026-12-07 08:58:49.700705 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
| 3          | 200000 | 2026-12-07 08:58:50.204354 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
| 4          | 200000 | 2026-12-07 08:58:50.725130 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
| 5          | 200000 | 2026-12-07 08:58:51.237984 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
| 6          | 200000 | 2026-12-07 08:58:51.749264 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
| 7          | 200000 | 2026-12-07 08:58:52.261736 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
| 8          | 200000 | 2026-12-07 08:58:52.769466 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
| 9          | 200000 | 2026-12-07 08:58:53.278401 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
| 10         | 200000 | 2026-12-07 08:58:53.786679 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
| 11         | 200000 | 2026-12-07 08:58:54.303959 | ORD_101  | ea9b66cf-2a62-469c-889e-afb459339a4d |
```

To fix this we pick one unique column from Payment table in our case we picked requestId so we mark `request_id` as UNIQUE CONSTRAINT in [Payment.java](src/main/java/com/booking/paymentservice/entity/Payment.java) that trigger `DataIntegrityViolationException` if same `requestId` sent for payment so we handle this exception in [PaymentConsumer.java](src/main/java/com/booking/paymentservice/consumer/PaymentConsumer.java).

```
2026-12-07T10:47:11.663+05:30  INFO 6177 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=87ddf028-b40e-41bc-816d-9e82ce2d0d67, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]
Hibernate: select next_val as id_val from payment_seq for update
Hibernate: update payment_seq set next_val= ? where next_val=?
Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T10:47:11.733+05:30  INFO 6177 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Payment processed
2026-12-07T10:47:11.735+05:30  INFO 6177 --- [payment-service] [ntainer#0-0-C-1] o.a.k.c.c.i.ClassicKafkaConsumer         : [Consumer clientId=consumer-ORDERS-GROUP-1, groupId=ORDERS-GROUP] Seeking to offset 1 for partition ORDER-TOPIC-1
2026-12-07T10:47:11.735+05:30  INFO 6177 --- [payment-service] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : Record in retry and not yet recovered
2026-12-07T10:47:12.163+05:30  INFO 6177 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Consumer: Received order event OrderEvent[requestId=87ddf028-b40e-41bc-816d-9e82ce2d0d67, orderId=ORD_101, productName=Mobile, quantity=2, price=100000.0]
Hibernate: insert into payment (amount,created_at,order_id,request_id,payment_id) values (?,?,?,?,?)
2026-12-07T10:47:12.189+05:30  WARN 6177 --- [payment-service] [ntainer#0-0-C-1] org.hibernate.orm.jdbc.error             : HHH000247: ErrorCode: 1062, SQLState: 23000
2026-12-07T10:47:12.190+05:30  WARN 6177 --- [payment-service] [ntainer#0-0-C-1] org.hibernate.orm.jdbc.error             : Duplicate entry '87ddf028-b40e-41bc-816d-9e82ce2d0d67' for key 'payment.UK962c3nwfiqwqfdccrtfyppyjm'
2026-12-07T10:47:12.196+05:30  WARN 6177 --- [payment-service] [ntainer#0-0-C-1] c.b.p.consumer.PaymentConsumer           : Duplicate payment attempt detected for Order ID:ORD_101 skipping processing 
```
