package ru.oxelen.kafkatest.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import static ru.oxelen.kafkatest.config.Topics.ORDERS_CREATED;
import static ru.oxelen.kafkatest.config.Topics.ORDERS_PROCESSED;

@Configuration
public class KafkaTopicConfig {


    @Bean
    public NewTopic ordersCreated() {
        return TopicBuilder.name(ORDERS_CREATED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic ordersProcessed() {
        return TopicBuilder.name(ORDERS_PROCESSED).partitions(3).replicas(1).build();
    }
}
