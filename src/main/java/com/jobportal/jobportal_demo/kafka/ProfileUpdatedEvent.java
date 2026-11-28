package com.jobportal.jobportal_demo.kafka;

import java.time.Instant;

/**
 * Event published when a job seeker updates their profile.
 * Serialized to JSON by Spring Kafka's JsonSerializer.
 */
public record ProfileUpdatedEvent(Integer userId, String email, Instant occurredAt) {
}
