package com.jobportal.jobportal_demo.kafka;

import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * Consumes profile events and keeps the most recent ones in memory,
 * standing in for a recruiter notification feed.
 */
@Service
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);
    private static final int MAX_EVENTS = 50;

    private final Deque<ProfileUpdatedEvent> recentEvents = new ConcurrentLinkedDeque<>();

    @KafkaListener(topics = "${app.kafka.topic.profile-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void onProfileUpdated(ProfileUpdatedEvent event) {
        log.info("Received {}", event);
        recentEvents.addFirst(event);
        while (recentEvents.size() > MAX_EVENTS) {
            recentEvents.pollLast();
        }
    }

    /** Newest first. */
    public List<ProfileUpdatedEvent> getRecentEvents() {
        return new ArrayList<>(recentEvents);
    }
}
