package com.jobportal.jobportal_demo.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

    /**
     * Created on startup by Spring's KafkaAdmin if it does not exist yet.
     * 3 partitions: events are keyed by userId, so one user's events stay in order
     * on a single partition while different users can be consumed in parallel.
     * 1 replica because local development runs a single broker.
     */
    @Bean
    public NewTopic profileEventsTopic(@Value("${app.kafka.topic.profile-events}") String topic) {
        return TopicBuilder.name(topic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
