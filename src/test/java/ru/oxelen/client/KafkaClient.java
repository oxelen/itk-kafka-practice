package ru.oxelen.client;

import io.qameta.allure.Step;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import ru.oxelen.kafkatest.dto.OrderResult;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static ru.oxelen.kafkatest.config.Topics.ORDERS_PROCESSED;

public class KafkaClient implements AutoCloseable {
    private final Consumer<String, OrderResult> consumer;

    public KafkaClient(ConsumerFactory<String, OrderResult> factory) {
        this.consumer = factory.createConsumer(
                "test-group-" + UUID.randomUUID(),
                null
        );

        consumer.subscribe(List.of(ORDERS_PROCESSED));
    }

    @Step("Ожидание OrderResult из топика orders.processed. Id = {orderId}")
    public ConsumerRecord<String, OrderResult> poll(String orderId) {
        return await()
                .alias("Waiting for order " + orderId)
                .pollInSameThread()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(200))
                .until(
                        () -> findRecord(orderId),
                        Objects::nonNull
                );
    }

    private ConsumerRecord<String, OrderResult> findRecord(String orderId) {
        ConsumerRecords<String, OrderResult> records = KafkaTestUtils.getRecords(
                consumer,
                Duration.ofMillis(300)
        );

        for (ConsumerRecord<String, OrderResult> record : records) {
            if (record != null & orderId.equals(record.value().id())) {
                return record;
            }
        }

        return null;
    }

    @Override
    public void close() {
        consumer.close();
    }
}
