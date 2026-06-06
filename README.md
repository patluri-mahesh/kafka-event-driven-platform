# 📨 Kafka Event-Driven Platform

A fully working event-driven backend using Apache Kafka and Spring Boot 3. Implements all production-critical Kafka patterns: retry topics, Dead Letter Topics, Outbox pattern, and idempotent consumers.

## Patterns Implemented

| Pattern | Class | Purpose |
|---|---|---|
| **Retry Topics** | `OrderEventConsumer` | Auto-retry failed messages with backoff |
| **Dead Letter Topic** | `OrderEventConsumer.handleDlt()` | Catch exhausted messages |
| **Outbox Pattern** | `OutboxWriter` + `OutboxPublisher` | Atomic DB + Kafka write |
| **Idempotent Consumer** | `IdempotencyService` | Skip duplicate events |
| **Idempotent Producer** | `KafkaProducerConfig` | Prevent duplicate publishes |
| **DLT Persistence** | `DltHandlerService` | Store failed events for review |

## Architecture

```
HTTP Request
     │
     ▼
OrderController
     │
     ▼
OrderService ──────────── DB Transaction ──────┐
     │                                         │
     ├── Save Order entity                     │
     └── OutboxWriter.writeOrderEvent()        │
              │  (same transaction)            │
              ▼                                │
         outbox_events table ◀─────────────────┘
              │
              │ (every 5 seconds)
              ▼
        OutboxPublisher (Scheduler)
              │
              ▼
         Kafka Topic: order.order-events
              │
              ▼
    OrderEventConsumer
              │
              ├── IdempotencyService.isAlreadyProcessed()
              │       └── YES → skip (duplicate)
              │       └── NO  → process
              │
              ├── OrderProcessingService.process()
              │       └── SUCCESS → markAsProcessed()
              │       └── FAIL    → re-throw (triggers retry)
              │
              ▼ (on failure)
    order.order-events.retry-1 (1 min delay)
              ▼
    order.order-events.retry-2 (5 min delay)
              ▼
    order.order-events.DLT
              │
              ▼
    DltHandlerService → persist to failed_events table + alert
```

## Quick Start

```bash
git clone https://github.com/patluri-mahesh/kafka-event-driven-platform.git
cd kafka-event-driven-platform

# Start Kafka + PostgreSQL + Kafka UI
docker-compose up -d zookeeper kafka postgres kafka-ui

# Build and run the app
mvn spring-boot:run

# Kafka UI available at: http://localhost:8888
```

## Sample API Calls

```bash
# Create order via Outbox (guaranteed delivery)
curl -X POST http://localhost:8090/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "CUST-001",
    "customerEmail": "customer@example.com",
    "totalAmount": 250.00
  }'

# Create order via direct publish (for comparison)
curl -X POST http://localhost:8090/api/orders/direct \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "CUST-002",
    "customerEmail": "customer2@example.com",
    "totalAmount": 150.00
  }'

# Get all orders
curl http://localhost:8090/api/orders

# View failed DLT events (for monitoring)
curl http://localhost:8090/api/orders/failed-events
```

## Running Tests

```bash
mvn test
```

## Project Structure

```
kafka-event-driven-platform/
├── src/main/java/com/kafka/
│   ├── config/
│   │   ├── KafkaTopicConfig.java       # Topic definitions (main, retry, DLT)
│   │   ├── KafkaProducerConfig.java    # Idempotent producer config
│   │   └── KafkaConsumerConfig.java    # Consumer factory + concurrency
│   ├── producer/
│   │   └── OrderEventProducer.java     # Direct + outbox publishing
│   ├── consumer/
│   │   ├── OrderEventConsumer.java     # @RetryableTopic + @DltHandler
│   │   └── PaymentEventConsumer.java   # Payment event consumer
│   ├── outbox/
│   │   ├── OutboxWriter.java           # Writes events to outbox table
│   │   └── OutboxPublisher.java        # Scheduler polls + publishes to Kafka
│   ├── retry/
│   │   ├── IdempotencyService.java     # DB-backed duplicate detection
│   │   └── DltHandlerService.java      # DLT persistence + alerting
│   ├── service/
│   │   ├── OrderService.java           # Business logic + event publish
│   │   ├── OrderProcessingService.java # Handles order events
│   │   └── PaymentProcessingService.java
│   ├── model/
│   │   ├── event/                      # Kafka event POJOs
│   │   └── entity/                     # JPA entities (Order, Outbox, ProcessedEvent, FailedEvent)
│   ├── repository/                     # Spring Data JPA repos
│   ├── controller/                     # REST API
│   ├── dto/                            # Request/Response DTOs
│   └── exception/                      # Global exception handler
├── src/test/                           # Unit tests
├── docker-compose.yml                  # Kafka + PostgreSQL + Kafka UI
├── Dockerfile
└── docs/
    └── patterns.md
```

## Tech Stack

- Java 17, Spring Boot 3.2
- Apache Kafka, Spring Kafka
- PostgreSQL, Spring Data JPA
- Micrometer + Prometheus
- Docker Compose
