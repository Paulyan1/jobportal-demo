package com.jobportal.jobportal_demo.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

import com.jobportal.jobportal_demo.config.KafkaConfig;

/**
 * Sends an event through an in-memory Kafka broker and checks the listener receives it.
 * Loads only the Kafka beans, so no MySQL or local Kafka install is needed.
 */
@SpringBootTest(
        classes = {KafkaConfig.class, KafkaProducerService.class, KafkaConsumerService.class},
        properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@ImportAutoConfiguration({KafkaAutoConfiguration.class, JacksonAutoConfiguration.class})
@EmbeddedKafka(partitions = 3, topics = "jobportal.profile-events")
class KafkaRoundTripTest {

    @Autowired
    private KafkaProducerService producer;

    @Autowired
    private KafkaConsumerService consumer;

    @Test
    void publishedEventIsConsumed() throws Exception {
        ProfileUpdatedEvent event = new ProfileUpdatedEvent(42, "seeker@example.com", Instant.parse("2026-11-27T12:00:00Z"));

        producer.publishProfileUpdated(event).get(10, TimeUnit.SECONDS);

        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (consumer.getRecentEvents().isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        assertThat(consumer.getRecentEvents()).containsExactly(event);
    }
}
