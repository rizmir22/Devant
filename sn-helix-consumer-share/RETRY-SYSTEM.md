# Graduated Retry & Dead Letter Queue System

## 1. Architecture Overview

Messages flow through a 3-tier retry chain before landing in a dead letter queue:

```
Main Topic (100ms poll) ──fail──► retry-15m (15min poll) ──fail──► retry-30m (30min poll) ──fail──► DLQ
```

All three consumers share the same processing sequence (`sn-helix-consumer-inboundSequence`), which routes messages by their `direction` field to either `HelixToSnSequence` or `SnToHelixSequence`. Each tier has its own error sequence that escalates to the next tier.

### Files

| File | Purpose |
|------|---------|
| `artifacts/inbound-endpoints/sn-helix-consumer.xml` | Main consumer (100ms poll) |
| `artifacts/inbound-endpoints/sn-helix-consumer-15-min.xml` | 15-min retry consumer |
| `artifacts/inbound-endpoints/sn-helix-consumer-30-min.xml` | 30-min retry consumer |
| `artifacts/sequences/sn-helix-consumer-inboundSequence.xml` | Shared processing sequence (routes by `direction`) |
| `artifacts/sequences/HelixToSnSequence.xml` | Helix → ServiceNow processing |
| `artifacts/sequences/SnToHelixSequence.xml` | ServiceNow → Helix processing |
| `artifacts/sequences/sn-helix-consumer-inboundErrorSequence.xml` | Main error → `${KAFKA_RETRY_15M_TOPIC}` |
| `artifacts/sequences/sn-helix-consumer-15-min-inboundErrorSequence.xml` | 15-min error → `${KAFKA_RETRY_30M_TOPIC}` |
| `artifacts/sequences/sn-helix-consumer-30-min-inboundErrorSequence.xml` | 30-min error → `${KAFKA_DLQ_TOPIC}` |
| `artifacts/local-entries/KafkaConnection.xml` | Shared Kafka producer connection (`acks=all`) |

All paths are relative to `src/main/wso2mi/`.

---

## 2. Kafka Topic & Consumer Configuration

| | Main | 15-min Retry | 30-min Retry | DLQ |
|--|------|-------------|-------------|-----|
| **Topic** | `${KAFKA_TOPIC_NAME}` | `${KAFKA_RETRY_15M_TOPIC}` | `${KAFKA_RETRY_30M_TOPIC}` | `${KAFKA_DLQ_TOPIC}` |
| **Group ID** | `${KAFKA_GROUP_ID}` | `${KAFKA_RETRY_15M_GROUP_ID}` | `${KAFKA_RETRY_30M_GROUP_ID}` | — |
| **Poll Interval** | 100ms | 900,000ms (15min) | 1,800,000ms (30min) | — |
| **max.poll.interval.ms** | 300,000 (5min) | 1,200,000 (20min) | 2,100,000 (35min) | — |
| **max.poll.records** | 500 | 500 | 500 | — |
| **On Failure** | → retry-15m | → retry-30m | → DLQ | Manual review |

Key settings shared by all consumers:

- `enable.auto.commit=false` — offsets are committed only after successful processing
- `isolation.level=read_committed` — only read committed transactional records
- `auto.offset.reset=earliest` — start from the beginning if no committed offset exists
- `sequential=true` — process messages one at a time
- `failure.retry.count=0` — no local retries; failures immediately invoke the error sequence

---

## 3. Rollback-First Safety Pattern

Every error sequence uses the same `SET_ROLLBACK_ONLY` pattern to guarantee at-least-once delivery:

```
1. SET_ROLLBACK_ONLY = true          ← prevent offset commit immediately
2. Enrich message with retry metadata (script mediator)
3. Publish enriched message to next-tier Kafka topic
4. SET_ROLLBACK_ONLY = false          ← allow offset commit only after successful publish
```

**Why this works:** If the Kafka publish in step 3 throws an exception, the sequence dies before reaching step 4. The rollback flag stays `true`, so WSO2 MI does not commit the consumer offset. On the next poll, the consumer re-fetches the same message and the error sequence runs again.

**Key enablers:**
- `enable.auto.commit=false` — MI controls when offsets are committed
- `isolation.level=read_committed` — prevents reading uncommitted messages
- `acks=all` on the producer (`KafkaConnection.xml`) — ensures the publish is fully replicated before returning success

---

## 4. Retry Metadata Schema

Each error sequence appends retry metadata to the original message payload before publishing to the next tier:

```json
{
  "direction": "helix-to-sn",
  "...original fields...": "...",
  "retryMetadata": {
    "originalTopic": "sn-helix-main",
    "totalAttempts": 2,
    "currentTopic": "sn-helix-retry-30m",
    "errors": [
      {
        "tier": "main",
        "timestamp": "2025-01-15T10:00:00.000Z",
        "errorCode": "302",
        "errorMessage": "Connection refused"
      },
      {
        "tier": "retry-15m",
        "timestamp": "2025-01-15T10:15:01.000Z",
        "errorCode": "500",
        "errorMessage": "Internal server error"
      }
    ]
  }
}
```

- `totalAttempts` increments at each tier
- `errors` array grows with one entry per failure, capturing the tier, timestamp, and error details
- If the original payload can't be parsed as JSON, it's wrapped as `{ "rawMessage": "..." }`

---

## 5. Current Timing Behavior (Batch-Poll)

The `interval` parameter controls **poll frequency**, not per-message delay.

**How it works:**
1. Consumer sleeps for the configured `interval`
2. Wakes up and fetches **all available messages** (up to `max.poll.records=500`)
3. Processes them back-to-back sequentially (`sequential=true`)
4. Sleeps again for `interval` milliseconds

**Example:** 10 messages land in `sn-helix-retry-15m` over the course of 14 minutes. The consumer wakes at the 15-minute mark, fetches all 10, processes them in seconds, then sleeps for another 15 minutes.

**Implication:** Messages don't each get their own 15-minute delay from the time they failed. They all wait until the next poll cycle, which could be anywhere from 0 to 15 minutes depending on when they arrived.

---

## 6. Achieving Per-Message Delay (Future Reference)

Four approaches are documented below. The current batch-poll design is intentional — this section serves as a reference if per-message delay becomes a requirement.

### Approach A: Timestamp-Based Gating (Recommended for WSO2 MI)

**Concept:** Stamp each message with a `retryAfter` timestamp when publishing to the retry topic. The retry consumer checks if the current time has passed `retryAfter` before processing. If the message isn't ready, re-publish it to the same topic (back of the queue) and skip.

**Changes needed:**

1. **Error sequences** — add a `retryAfter` field in the script mediator:
   ```javascript
   retryMetadata.retryAfter = new Date(Date.now() + 15 * 60 * 1000).toISOString();
   ```

2. **Dedicated gating sequences** for retry consumers (e.g., `sn-helix-consumer-15-min-inboundSequence.xml`) instead of sharing the main inbound sequence:
   ```
   1. Parse message, read retryMetadata.retryAfter
   2. Compare with current time
   3. IF now < retryAfter:
        - Re-publish to SAME topic (back of queue)
        - SET_ROLLBACK_ONLY = false (commit offset — message is re-queued)
        - STOP (don't process)
   4. ELSE:
        - Proceed to normal sn-helix-consumer-inboundSequence processing
   ```

3. **Reduce poll interval** to something short (e.g., 30 seconds) so the consumer frequently checks for ready messages.

**Pros:**
- True per-message delay from time of failure
- Works within WSO2 MI + Kafka natively, no external dependencies

**Cons:**
- Messages cycle through the topic repeatedly until ready (extra Kafka I/O)
- Ordering not guaranteed (re-enqueued messages go to end of partition)
- Need a max re-enqueue count to prevent infinite loops
- Higher Kafka throughput due to re-publishing

**Example flow:**
```
Message fails at 10:00 → published to retry-15m with retryAfter=10:15
Consumer polls at 10:00:30 → 10:00 < 10:15 → re-publish, skip
Consumer polls at 10:01:00 → 10:01 < 10:15 → re-publish, skip
...
Consumer polls at 10:15:30 → 10:15 >= 10:15 → PROCESS
```

---

### Approach B: Kafka `pause()`/`resume()` (Not available in WSO2 MI)

**Concept:** Use the native Kafka consumer API to `pause()` a partition when a message isn't ready, then `resume()` via a timer.

**Why it doesn't work:** WSO2 MI's `KafkaMessageConsumer` inbound endpoint abstracts away the Kafka consumer API. There's no access to `consumer.pause()`, `consumer.resume()`, or partition-level control. The inbound endpoint handles polling internally.

---

### Approach C: External Scheduler / Delay Queue (Over-engineered)

**Concept:** Use an external delay mechanism — Redis sorted sets with score = retry timestamp, a database-backed scheduler with a `retry_at` column, or cloud-native options like AWS SQS delay queues or GCP Cloud Tasks.

**Why it's overkill:** Introduces external infrastructure dependencies. The WSO2 MI + Kafka setup is self-contained. Only consider this if per-message delay precision is business-critical and Approach A creates too much Kafka churn.

---

### Approach D: `max.poll.records=1` + Long Interval (Simple but limited)

**Concept:** Set `max.poll.records=1` on retry consumers. Each poll fetches exactly 1 message, and the next message waits for the full interval.

**Change:**
```xml
<!-- In sn-helix-consumer-15-min.xml -->
<parameter name="max.poll.records">1</parameter>
<parameter name="interval">900000</parameter>  <!-- already 15 min -->
```

**Behavior:**
- Poll 1: fetch 1 message, process it → wait 15 minutes
- Poll 2: fetch 1 message, process it → wait 15 minutes
- ...and so on

**Pros:**
- One-parameter change
- Each message gets ~15 min spacing between processing

**Cons:**
- Delay is **between messages**, not **per message from time of failure**. If 10 messages are queued, the 10th waits ~150 minutes (10 x 15min), not 15 minutes
- Throughput bottleneck — large backlogs drain very slowly
- Not true per-message delay from failure time; it's sequential spacing

---

### Recommendation

| Need | Approach |
|------|----------|
| True per-message delay from failure time | **A (timestamp gating)** — each message gets its own countdown |
| Simple spacing between retries | **D (`max.poll.records=1`)** — one-line change, degrades under load |
| Best throughput/delay tradeoff | **Current batch-poll design** — messages wait at least 15/30 min, entire backlog clears in one batch |

The current batch-poll design is the best tradeoff for this system. It provides approximate delay (messages wait at least 15/30 minutes) with good throughput (entire backlog clears in one batch). Switch to Approach A only if the business requires each message to wait exactly 15 minutes from its individual failure time.
