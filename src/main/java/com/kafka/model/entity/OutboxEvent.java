package com.kafka.model.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

/**
 * Outbox table — events written atomically with business entity.
 * A scheduler polls this table and publishes unpublished events to Kafka.
 * Guarantees no event is lost even if Kafka is temporarily unavailable.
 */
@Entity
@Table(name = "outbox_events")
@Getter @Setter @Builder @NoArgsConstructor @AllArgsConstructor
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String topic;

    @Column(nullable = false)
    private String eventKey;

    @Column(nullable = false)
    private String eventType;

    @Column(nullable = false, columnDefinition = "TEXT")
    private String payload;   // JSON serialized event

    @Column(nullable = false)
    private boolean published;

    private int retryCount;

    @Column(updatable = false)
    private LocalDateTime createdAt;
    private LocalDateTime publishedAt;

    @PrePersist
    protected void onCreate() {
        createdAt = LocalDateTime.now();
        published = false;
        retryCount = 0;
    }
}