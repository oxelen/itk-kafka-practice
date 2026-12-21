package ru.oxelen.kafkatest.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.oxelen.kafkatest.dto.OrderEvent;
import ru.oxelen.kafkatest.dto.OrderResult;
import ru.oxelen.kafkatest.dto.OrderStatus;

import java.math.BigDecimal;

@Service
public class OrderService {
    public OrderResult process(OrderEvent orderEvent) {
        OrderStatus status = isValidAmount(orderEvent.amount())
                ? OrderStatus.ACCEPTED
                : OrderStatus.REJECTED;

        return new OrderResult(orderEvent.id(), orderEvent.amount(), status);
    }

    private boolean isValidAmount(BigDecimal amount) {
        return amount != null && amount.compareTo(BigDecimal.ZERO) > 0;
    }
}
