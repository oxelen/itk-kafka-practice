package ru.oxelen.kafkatest.consumer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.oxelen.kafkatest.dto.OrderEvent;
import ru.oxelen.kafkatest.dto.OrderResult;
import ru.oxelen.kafkatest.service.OrderService;

import static ru.oxelen.kafkatest.config.Topics.ORDERS_CREATED;
import static ru.oxelen.kafkatest.config.Topics.ORDERS_PROCESSED;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderConsumer {
    private final OrderService orderService;
    private final KafkaTemplate<String, OrderResult> kafkaTemplate;

    @KafkaListener(topics = ORDERS_CREATED)
    public void consume(OrderEvent orderEvent) {
        log.info("Received order event {}", orderEvent);

        OrderResult result = orderService.process(orderEvent);
        kafkaTemplate.send(ORDERS_PROCESSED, result);
    }
}
