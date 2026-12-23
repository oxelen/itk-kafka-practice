package ru.oxelen.test;

import io.qameta.allure.Feature;
import io.qameta.allure.Severity;
import io.qameta.allure.SeverityLevel;
import io.qameta.allure.Story;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.TopicDescription;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.Map;

import static ru.oxelen.kafkatest.config.Topics.ORDERS_CREATED;
import static ru.oxelen.kafkatest.config.Topics.ORDERS_PROCESSED;

@Feature("Kafka Connection")
@Slf4j
public class KafkaConnectionTest extends BaseTest {
    @Autowired
    private KafkaAdmin kafkaAdmin;

    @Test
    @DisplayName("Тест соединения Kafka")
    @Story("Тест соединения kafka")
    @Severity(SeverityLevel.BLOCKER)
    public void testKafkaConnection() {
        Assertions.assertTrue(kafka.isRunning());

        log.info("Kafka bootstrap server address is {}", kafka.getBootstrapServers());
    }


    @Test
    @DisplayName("Тест наличия топиков")
    @Story("Тесты наличия топиков")
    @Severity(SeverityLevel.BLOCKER)
    public void kafkaTopicsShouldExist() {
        Map<String, TopicDescription> topics =
                kafkaAdmin.describeTopics(
                        ORDERS_CREATED,
                        ORDERS_PROCESSED
                );

        Assertions.assertTrue(topics.containsKey(ORDERS_CREATED));
        Assertions.assertTrue(topics.containsKey(ORDERS_PROCESSED));
    }
}
