package com.kafka.repository;

import com.kafka.model.entity.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, Long> {
    boolean existsByEventIdAndConsumerGroup(String eventId, String consumerGroup);
    Optional<ProcessedEvent> findByEventId(String eventId);
}