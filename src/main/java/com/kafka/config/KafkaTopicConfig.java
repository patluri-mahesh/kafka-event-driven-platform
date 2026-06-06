package com.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Defines all Kafka topics used in the platform.
 *
 * Naming convention:
 *   <domain>.<entity>-events          — main topic
 *   <domain>.<entity>-events.retry-N  — retry topics (N = attempt number)
 *   <domain>.<entity>-events.DLT      — dead letter topic
 */
@Configuration
public class KafkaTopicConfig {

    // Order topics
    public static final String ORDER_EVENTS         = "order.order-events";
    public static final String ORDER_RETRY_1        = "order.order-events.retry-1";
    public static final String ORDER_RETRY_2        = "order.order-events.retry-2";
    public static final String ORDER_DLT            = "order.order-events.DLT";

    // Payment topics
    public static final String PAYMENT_EVENTS       = "payment.payment-events";
    public static final String PAYMENT_RETRY_1      = "payment.payment-events.retry-1";
    public static final String PAYMENT_DLT          = "payment.payment-events.DLT";

    @Bean public NewTopic orderEventsTopic() {
        return TopicBuilder.name(ORDER_EVENTS).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic orderRetry1Topic() {
        return TopicBuilder.name(ORDER_RETRY_1).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic orderRetry2Topic() {
        return TopicBuilder.name(ORDER_RETRY_2).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic orderDltTopic() {
        return TopicBuilder.name(ORDER_DLT).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic paymentEventsTopic() {
        return TopicBuilder.name(PAYMENT_EVENTS).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic paymentRetry1Topic() {
        return TopicBuilder.name(PAYMENT_RETRY_1).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic paymentDltTopic() {
        return TopicBuilder.name(PAYMENT_DLT).partitions(3).replicas(1).build();
    }
}