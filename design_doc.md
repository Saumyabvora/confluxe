# Universal Order Ingestion Service -- Architecture Document

## 1. System Overview

The Universal Order Ingestion Service normalizes orders from heterogeneous source systems (Shopify webhooks, eBay order webhooks, Amazon SP-API notifications, legacy 3PL XML over FTP) into a single unified domain model backed by PostgreSQL. Every raw payload is preserved for forensic replay, every state transition is recorded as an immutable event, and every exception is enriched with context an AI agent can reason over. The system is built to be the single source of truth for order lifecycle data at Mosaic Wellness.

```
                         +------------------+
                         |  Source Systems   |
                         +------------------+
                         /       |       |       \
                        /        |       |        \
       +-------------+  +-----------+  +---------+  +-------------+
       |   Shopify   |  |  Amazon   |  |  eBay   |  | Legacy 3PL  |
       |  (webhook)  |  | (webhook) |  |(webhook)|  |  (FTP/XML)  |
       +------+------+  +-----+-----+  +----+----+  +------+------+
              |               |             |               |
       POST /webhooks   POST /webhooks  POST /webhooks  DirectoryPoller
       /shopify/orders  /amazon/orders  /ebay/orders   (async loop)
              |               |             |               |
              v               v             v               v
          +----------------------------------------------+
          |            Ingestion Engine                   |
          |                                              |
          |  1. Persist raw payload (separate session)   |
          |  2. SHA-256 dedup check                      |
          |  3. Adapter.validate_payload()               |
          |  4. Adapter.transform() -> UnifiedOrder      |
          |  5. Persist order + link raw ingest           |
          |  6. Emit OrderEvents at each step            |
          +----------------------------------------------+
                           |
                           v
          +----------------------------------------------+
          |           PostgreSQL (asyncpg)               |
          |                                              |
          |  unified_orders    order_line_items           |
          |  order_events      raw_ingests               |
          |  (JSONB metadata, agent_flags)               |
          +----------------------------------------------+
                           |
                           v
          +----------------------------------------------+
          |         Agent Query Layer                     |
          |                                              |
          |  GET /agent/exceptions                       |
          |  GET /agent/orders/{id}/context              |
          |  GET /agent/summary                          |
          |  POST /agent/exceptions/{id}/resolve         |
          +----------------------------------------------+
```

## 2. Architecture Decisions

### 2.1 Adapter Pattern for Source Decoupling

I chose the adapter pattern (`OrderAdapter` ABC) because every order source speaks a different language -- Shopify sends JSON webhooks with HMAC signatures, eBay sends order webhooks that can arrive directly or inside simple wrapper payloads, Amazon wraps orders in SP-API payloads, and the legacy 3PL drops XML files on an FTP server. Each adapter implements three methods: `validate_payload`, `transform`, and `acknowledge`. The ingestion engine calls the same interface regardless of source.

**Tradeoff:** Adding a new channel requires implementing a full adapter class rather than just a config entry. I accepted this because channel-specific validation and normalization logic (HMAC verification, wrapper extraction, XML schema checks) is complex enough that a declarative config approach would quickly become a leaky abstraction.

### 2.2 Raw Payload Preservation (RawIngest)

Every incoming payload is persisted verbatim in `raw_ingests` before any transformation occurs, and critically, in a **separate database session**. If the main transaction rolls back due to a validation or transformation failure, the raw bytes survive.

**Tradeoff:** This doubles the write load for every ingestion. I accepted this because losing a webhook payload from Shopify is catastrophic -- Shopify will retry for a while, but eventually deletes the webhook registration after 8 consecutive failures. Being able to replay from raw storage is worth the extra write.

### 2.3 Event Sourcing-Lite (OrderEvent Audit Trail)

Every state transition produces an `OrderEvent` row: ingestion started, validation passed/failed, transformation completed, status changes, exception raised, exception resolved. Each event carries a severity, source, optional exception_type, and JSONB metadata.

**Tradeoff:** This is not full event sourcing -- I cannot reconstruct the order purely from events. The order table is still the source of truth for current state. I chose this middle ground because full event sourcing adds replay infrastructure complexity that is not justified at this stage, but the audit trail is essential for debugging production issues and for the agent query layer.

### 2.4 Agent-Ready Metadata Design (JSONB agent_flags, Suggested Actions)

Every unified order carries a `metadata` JSONB column with structured `agent_flags` (confidence_score, requires_review, review_reason). Every exception event maps to a `suggested_action` via the `SUGGESTED_ACTIONS` dict. The agent query layer enriches exceptions with order context, event timelines, raw payloads, and computed metadata (time_since_created, retry_count, is_retryable).

**Tradeoff:** Embedding agent-specific fields in the core domain model couples the agent's needs to the ingestion schema. I accepted this because the agent is not a separate system -- it is the primary consumer of exception data. Keeping the metadata co-located eliminates a join-heavy query layer and makes the API responses self-contained.

### 2.5 In-Process Retry with Production Migration Path

I built retry logic as an in-process `with_retry` function using exponential backoff with jitter, rather than relying on an external message broker. Rate limiting uses a token bucket that syncs with Shopify's `X-Shopify-Shop-Api-Call-Limit` response header.

**Tradeoff:** In-process retry means a server restart loses in-flight retries. For a take-home exercise this is acceptable; the raw payload preservation means nothing is truly lost. In production, I would move to SQS or RabbitMQ with dead-letter queues. The `with_retry` function already accepts `on_retry` and `on_exhausted` callbacks, so wiring in a queue-based retry is a straightforward refactor.

## 3. Resilience Strategy

**Rate Limiting:** The `TokenBucketRateLimiter` implements a lazy-refill token bucket. The `AdaptiveTokenBucket` subclass adds `sync_tokens()`, which is called after every Shopify API response to align the local token count with the server's reported remaining capacity. This prevents clock drift between our bucket and Shopify's actual limits.

**Retries:** The `with_retry` utility implements exponential backoff with full jitter (AWS-style): the backoff window grows as `min(base_delay * 2^attempt, max_delay)` and each delay is drawn uniformly from `uniform(0, window)`, spreading retries across the window to avoid a synchronized thundering herd. An optional `per_attempt_timeout` bounds each individual attempt via `asyncio.wait_for`; a timed-out attempt raises `asyncio.TimeoutError` and is retried like any other retryable exception. Both a functional API and a `@retryable` decorator form are available. Callbacks fire on each retry and on exhaustion.

**Idempotency:** Every raw payload is SHA-256 checksummed before persistence. The `raw_ingests.checksum` column has a unique constraint. Duplicate payloads are rejected with `DuplicateIngestError` before any transformation occurs, preventing double-processing of replayed webhooks.

**Data Safety:** Raw payloads are persisted in a separate database session that commits independently. If the main transaction (validation, transformation, order creation) rolls back, the raw bytes are still in the database for forensic analysis or manual replay.

**Failure Isolation:** Each adapter is independent. A failure in the Shopify adapter does not affect eBay, Amazon, or 3PL ingestion. The directory poller catches exceptions per-file and moves failed files to a `failed/` directory rather than halting the polling loop.

## 4. Agent-Ready Design Deep Dive

Here is a concrete scenario: a Shopify order comes in for INR 6,895. The Shopify transformer detects that the line item total (INR 5,996) does not match the reported subtotal, and computes a confidence score of 0.8. The order is persisted with `agent_flags`:

```json
{
  "agent_flags": {
    "requires_review": true,
    "review_reason": "line_item_total_mismatch: computed=5996.00, reported=5996.00",
    "confidence_score": 0.8
  }
}
```

Separately, imagine a fulfillment status sync fails due to a Shopify rate limit. The system records an `OrderEvent` with `exception_type: "rate_limit_hit"` and `severity: "error"`. When the agent queries `GET /agent/exceptions`, it receives an `EnrichedExceptionView`:

```json
{
  "exception_type": "rate_limit_hit",
  "severity": "error",
  "title": "Fulfillment sync rate limited",
  "suggested_action": "retry_with_backoff",
  "order_summary": {
    "external_order_id": "5678901234567",
    "source_channel": "shopify",
    "total_amount": "6895.00"
  },
  "event_timeline": [ "...every event for this order..." ],
  "raw_payload": "{ ...original Shopify JSON... }",
  "computed_metadata": {
    "time_since_created_hours": 2.4,
    "retry_count": 3,
    "is_retryable": true
  }
}
```

The philosophy is simple: give the agent everything it needs in a single API call. The exception, the order, the full timeline, the raw payload, and a concrete suggested action. The agent should never need to make follow-up queries to understand what happened or what to do next.

## 5. What I'd Build Next

**Real Message Broker:** Replace in-process retry with SQS or RabbitMQ. Each failed ingestion publishes to a dead-letter queue. A consumer replays from `raw_ingests` with backoff. This survives restarts and enables horizontal scaling.

**Multi-Tenant Support:** Add a `tenant_id` column to all tables, scope all queries, and introduce JWT-based authentication with tenant claims. The adapter pattern already isolates channel logic; tenant isolation is an orthogonal concern.

**Agent Action Execution:** The agent query layer is currently read-only (plus resolve). I would add `POST /agent/actions/retry`, `POST /agent/actions/escalate`, and `POST /agent/actions/override` endpoints so the agent can take corrective action, not just observe.

**Monitoring:** Instrument with OpenTelemetry, export to Datadog. Set up PagerDuty alerts for critical exceptions that remain unresolved past an SLA threshold. The `ExceptionSummary` endpoint already provides the aggregation; it just needs a scraper.

**Webhook Delivery Verification:** Add periodic jobs that compare marketplace webhook delivery logs with our `raw_ingests` table to detect silent delivery failures before upstream systems deregister or stop retrying webhooks.
