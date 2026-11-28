package com.jobportal.jobportal_demo.kafka;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/kafka")
public class ProfileEventController {

    private final KafkaConsumerService consumer;

    public ProfileEventController(KafkaConsumerService consumer) {
        this.consumer = consumer;
    }

    /** Profile events the consumer has received so far, newest first. Requires login. */
    @GetMapping("/events/recent")
    public List<ProfileUpdatedEvent> recentEvents() {
        return consumer.getRecentEvents();
    }
}
