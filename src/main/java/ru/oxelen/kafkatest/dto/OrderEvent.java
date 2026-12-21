package ru.oxelen.kafkatest.dto;

import java.math.BigDecimal;

public record OrderEvent(
        String id,
        BigDecimal amount
) {
}
