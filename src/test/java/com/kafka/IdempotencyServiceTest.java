package com.kafka;

import com.kafka.model.entity.ProcessedEvent;
import com.kafka.repository.ProcessedEventRepository;
import com.kafka.retry.IdempotencyService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class IdempotencyServiceTest {

    @Mock private ProcessedEventRepository processedEventRepository;
    @InjectMocks private IdempotencyService idempotencyService;

    @Test
    void isAlreadyProcessed_ReturnsFalse_WhenNotProcessed() {
        when(processedEventRepository.existsByEventIdAndConsumerGroup(anyString(), anyString()))
            .thenReturn(false);
        assertThat(idempotencyService.isAlreadyProcessed("evt-001", "group-1")).isFalse();
    }

    @Test
    void isAlreadyProcessed_ReturnsTrue_WhenDuplicate() {
        when(processedEventRepository.existsByEventIdAndConsumerGroup("evt-001", "group-1"))
            .thenReturn(true);
        assertThat(idempotencyService.isAlreadyProcessed("evt-001", "group-1")).isTrue();
    }

    @Test
    void markAsProcessed_SavesRecord() {
        when(processedEventRepository.save(any(ProcessedEvent.class)))
            .thenReturn(new ProcessedEvent());
        idempotencyService.markAsProcessed("evt-001", "ORDER_CREATED", "group-1");
        verify(processedEventRepository).save(argThat(pe ->
            pe.getEventId().equals("evt-001") &&
            pe.getEventType().equals("ORDER_CREATED") &&
            pe.getConsumerGroup().equals("group-1")
        ));
    }
}