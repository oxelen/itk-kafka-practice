package ru.oxelen.kafkatest.dto;

import java.math.BigDecimal;

public record OrderResult(
        String id,
        BigDecimal amount,
        OrderStatus status
) {
}
