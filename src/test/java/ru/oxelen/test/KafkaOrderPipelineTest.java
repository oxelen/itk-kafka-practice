package ru.oxelen.test;

import io.qameta.allure.Feature;
import io.qameta.allure.Story;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvFileSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ru.oxelen.client.KafkaClient;
import ru.oxelen.fixtures.factory.OrderFactory;
import ru.oxelen.kafkatest.dto.OrderEvent;
import ru.oxelen.kafkatest.dto.OrderResult;
import ru.oxelen.kafkatest.dto.OrderStatus;

import java.math.BigDecimal;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static ru.oxelen.kafkatest.config.Topics.ORDERS_CREATED;

@Feature("Тесты order pipeline")
@RequiredArgsConstructor(onConstructor = @__(@Autowired))
public class KafkaOrderPipelineTest extends BaseTest {
    public static final String DATA_PATH = "/test/data/create-order-data.csv";

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final ConsumerFactory<String, OrderResult> consumerFactory;

    @ParameterizedTest(name = "{0}. Amount = {1}. Expected status = {2}")
    @CsvFileSource(resources = DATA_PATH, numLinesToSkip = 1)
    @Story("Валидация статуса заказа")
    public void orderPipeLineTest(
            String testName,
            BigDecimal amount,
            OrderStatus expectedStatus
    ) {
        OrderEvent event = OrderFactory.createOrder(amount);
        OrderResult expected = new OrderResult(event.id(), amount, expectedStatus);

        try (KafkaClient client = new KafkaClient(consumerFactory)) {
            kafkaTemplate.send(ORDERS_CREATED, event);

            ConsumerRecord<String, OrderResult> record = client.poll(event.id());
            OrderResult actual = record.value();

            assertThat(actual, notNullValue());
            assertThat(expected, equalTo(actual));
        }
    }
}
