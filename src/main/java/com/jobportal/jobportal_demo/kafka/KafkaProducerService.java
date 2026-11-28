package com.jobportal.jobportal_demo.kafka;

import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

@Service
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    private final KafkaTemplate<String, ProfileUpdatedEvent> kafkaTemplate;
    private final String topic;

    public KafkaProducerService(KafkaTemplate<String, ProfileUpdatedEvent> kafkaTemplate,
                                @Value("${app.kafka.topic.profile-events}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    /** Sends the event keyed by userId so all events for one user land on the same partition. */
    public CompletableFuture<SendResult<String, ProfileUpdatedEvent>> publishProfileUpdated(ProfileUpdatedEvent event) {
        return kafkaTemplate.send(topic, String.valueOf(event.userId()), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish {}", event, ex);
                    } else {
                        log.info("Published {} to partition {} offset {}", event,
                                result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                    }
                });
    }
}
