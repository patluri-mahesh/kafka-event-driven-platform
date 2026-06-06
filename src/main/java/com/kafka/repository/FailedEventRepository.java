package com.kafka.repository;

import com.kafka.model.entity.FailedEvent;
import com.kafka.model.entity.FailedEventStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface FailedEventRepository extends JpaRepository<FailedEvent, Long> {
    List<FailedEvent> findByStatus(FailedEventStatus status);
    List<FailedEvent> findByEventType(String eventType);
}