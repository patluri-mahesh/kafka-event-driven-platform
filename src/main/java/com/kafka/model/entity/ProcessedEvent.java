package com.kafka.model.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

/**
 * Idempotency store — tracks already-processed event IDs.
 * Before processing any Kafka message, check this table.
 * If eventId already exists, skip processing (duplicate detected).
 */
@Entity
@Table(name = "processed_events",
       indexes = @Index(name = "idx_event_id", columnList = "eventId", unique = true))
@Getter @Setter @Builder @NoArgsConstructor @AllArgsConstructor
public class ProcessedEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true)
    private String eventId;

    @Column(nullable = false)
    private String eventType;

    @Column(nullable = false)
    private String consumerGroup;

    @Column(updatable = false)
    private LocalDateTime processedAt;

    @PrePersist
    protected void onCreate() { processedAt = LocalDateTime.now(); }
}