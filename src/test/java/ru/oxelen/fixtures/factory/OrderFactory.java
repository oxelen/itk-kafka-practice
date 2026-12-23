package ru.oxelen.fixtures.factory;

import io.qameta.allure.Step;
import ru.oxelen.kafkatest.dto.OrderEvent;

import java.math.BigDecimal;
import java.util.UUID;

public class OrderFactory {
    private OrderFactory() {
    }

    @Step("Создать заказ с amount = {amount}")
    public static OrderEvent createOrder(BigDecimal amount) {
        return new OrderEvent(
                UUID.randomUUID().toString(),
                amount
        );
    }
}
