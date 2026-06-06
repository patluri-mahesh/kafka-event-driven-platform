# Kafka Patterns — Explained

## 1. Retry Topics

**Problem:** A consumer fails to process a message (e.g., downstream service is down).
Retrying immediately usually fails again for the same reason.

**Solution:** Route the message to a retry topic with a delay.

```
Main topic → fail → retry-1 (wait 1 min) → fail → retry-2 (wait 5 min) → fail → DLT
```

Spring Kafka's `@RetryableTopic` handles this automatically. You just annotate the consumer.

---

## 2. Dead Letter Topic (DLT)

**Problem:** Some messages are permanently unprocessable (bad data, missing dependencies).

**Solution:** After N retries, route to a DLT. A separate `@DltHandler` method handles it.

In production: the DLT handler should:
- Persist the failed event to a DB table
- Send an alert (PagerDuty, Slack)
- Expose a monitoring endpoint to inspect failures
- Allow ops teams to manually reprocess or discard

---

## 3. Outbox Pattern

**Problem:** You need to write to the DB and publish to Kafka atomically.
If Kafka is down when you publish, the event is lost but the DB record exists — inconsistency.

**Solution:**
1. In the same DB transaction: save your entity AND write to an `outbox_events` table.
2. A background scheduler reads unpublished outbox events and publishes to Kafka.
3. On success: mark as published. On failure: retry next cycle.

Trade-off: At-least-once delivery (scheduler may publish before marking as published if it crashes).
Consumer must handle duplicates via idempotency check.

---

## 4. Idempotent Consumer

**Problem:** Kafka guarantees at-least-once delivery. The same message may be delivered multiple times (e.g., consumer crashed after processing but before committing offset).

**Solution:** Before processing, check if the eventId was already processed.
Store processed eventIds in a DB table (or Redis).

```java
if (idempotencyService.isAlreadyProcessed(eventId, consumerGroup)) {
    return; // skip duplicate
}
// process...
idempotencyService.markAsProcessed(eventId, eventType, consumerGroup);
```

---

## 5. Idempotent Producer

**Problem:** Producer retries (on network errors) may result in duplicate messages sent to Kafka.

**Solution:** Enable `enable.idempotence=true` on the producer.
Kafka assigns each producer a PID and sequence number per partition, deduplicating at the broker level.
