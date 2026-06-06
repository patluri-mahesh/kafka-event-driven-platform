package com.kafka.model.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

/**
 * Stores events that ended up in the Dead Letter Topic (DLT).
 * Used for monitoring, alerting, and manual reprocessing.
 */
@Entity
@Table(name = "failed_events")
@Getter @Setter @Builder @NoArgsConstructor @AllArgsConstructor
public class FailedEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String eventId;

    @Column(nullable = false)
    private String eventType;

    @Column(nullable = false)
    private String topic;

    @Column(nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Column(columnDefinition = "TEXT")
    private String failureReason;

    private int retryCount;

    @Enumerated(EnumType.STRING)
    private FailedEventStatus status;

    @Column(updatable = false)
    private LocalDateTime failedAt;
    private LocalDateTime resolvedAt;

    @PrePersist
    protected void onCreate() {
        failedAt = LocalDateTime.now();
        if (status == null) status = FailedEventStatus.PENDING_REVIEW;
    }
}