# Interview Prep: Universal Order Ingestion Service — Lead Engineer at Confluxe

---

## SECTION 1: The 30-Second Pitch

> "I built a multi-source order ingestion service that normalizes orders from Shopify, Amazon, and legacy 3PL systems into a single unified domain model. The key design choices were: an adapter pattern that isolates all vendor-specific logic, an event-sourcing-lite audit trail that logs every state transition, and an agent-ready query layer where AI agents can get full exception context in a single API call. It's built with FastAPI, async SQLAlchemy on PostgreSQL, and runs in Docker. Shopify is fully implemented end-to-end; Amazon and 3PL are stubbed to demonstrate the extensibility of the adapter pattern."

---

## SECTION 2: Why This Tech Stack

### Python — "Why not Go/Node/Java?"

**Your answer:** Confluxe's Phase 1 is about speed-to-market. Python has the richest ecosystem for the specific things this service needs: Pydantic for schema validation (critical when you're normalizing data from 3+ sources with different schemas), SQLAlchemy for a mature ORM with first-class async support, and FastAPI for automatic OpenAPI docs that make the agent layer self-documenting. The team will likely need to iterate on transformation logic frequently as they onboard new brands — Python's expressiveness makes that fast.

**If pushed:** "Go would be better for raw throughput, but this service is I/O-bound (webhook reception, database writes), not CPU-bound. Python with asyncio handles that well. We're not processing millions of orders per second — we're processing hundreds per day with high data integrity requirements. Developer velocity matters more here."

### FastAPI — "Why not Django/Flask?"

**Your answer:** Three reasons: (1) Native async support — I need async for the database driver (asyncpg), the HTTP client (httpx for Shopify API), and the directory poller. Django's async story is still incomplete for ORM operations. (2) Pydantic-native — FastAPI uses Pydantic for request/response validation, which means my Shopify webhook schemas and domain schemas are the same type system. No serialization layer in between. (3) Dependency injection — FastAPI's `Depends()` system lets me inject the database session and service instances cleanly into routes without global state.

### PostgreSQL — "Why not MongoDB/DynamoDB?"

**Your answer:** The data is inherently relational — orders have line items, orders have events, orders link to raw ingests. These are foreign key relationships that I query with joins. At the same time, I need schema flexibility for vendor-specific metadata that varies by source. PostgreSQL gives me both: strict relational tables for the core domain, and JSONB columns for the flexible parts (shipping_address, metadata, agent_flags). I get the best of both worlds without running two databases.

**Key detail to mention:** "The JSONB columns are indexed and queryable. I can filter orders by `metadata->'agent_flags'->>'requires_review'` in SQL if needed. This isn't just a JSON blob dump — it's structured, queryable metadata."

### asyncpg — "Why not psycopg2?"

**Your answer:** asyncpg is the native async PostgreSQL driver for Python. Since the entire stack is async (FastAPI, SQLAlchemy async sessions, httpx), using a sync driver would block the event loop on every database call, defeating the purpose. asyncpg is also significantly faster than psycopg2 for async workloads — it uses PostgreSQL's native binary protocol instead of text parsing.

### SQLAlchemy 2.0 with async — "Why an ORM at all?"

**Your answer:** The domain model has 4 tables with relationships, JSONB columns, enum types, and computed defaults. Writing raw SQL for all of this would be error-prone and hard to maintain. SQLAlchemy 2.0's `mapped_column` style gives type-safe column definitions, and `selectinload` for eager loading solves the N+1 problem in async context where lazy loading isn't possible.

**Critical detail:** "I use `expire_on_commit=False` on the session factory. This is mandatory for async SQLAlchemy — without it, accessing any attribute after a commit raises `MissingGreenlet` because the lazy loader can't implicitly await."

### Alembic — "Why not just create_all?"

**Your answer:** `create_all()` can't handle schema evolution. When we add a field next month (maybe `fulfillment_carrier` on line items), we need a migration that alters the existing table without dropping data. Alembic's `--autogenerate` detects model changes and produces migration scripts. I use the async template so migrations run through the same asyncpg driver.

### httpx — "Why not requests/aiohttp?"

**Your answer:** httpx is the async HTTP client that mirrors the requests API. I need async for the Shopify REST API client because it's called within the same async pipeline as the database operations. httpx also has built-in timeout configuration and response streaming, which matters when Shopify returns large order payloads.

### Pydantic v2 — "What does it buy you?"

**Your answer:** Three things: (1) Shopify sends monetary values as strings — Pydantic validates the schema on ingestion before I touch the data. (2) The `model_validate()` method converts raw dicts to typed objects with validation errors, which I can catch and log as `OrderEvents`. (3) `from_attributes=True` lets me serialize SQLAlchemy ORM objects directly to API responses without a manual mapping layer.

**Key detail:** "I use `ConfigDict(extra='allow')` on the Shopify schema so that when Shopify adds new fields (which they do frequently), my webhook doesn't break. Unknown fields pass through silently."

---

## SECTION 3: Database Design Decisions

### Four Tables, Not Two or Eight

**UnifiedOrder, OrderLineItem, OrderEvent, RawIngest.** This is the minimum set that satisfies the requirements. I didn't merge line items into the order as a JSONB array because line items have their own fulfillment status that changes independently. I didn't split addresses into a separate table because they're always read with the order and never queried independently.

### UUID Primary Keys — "Why not auto-increment?"

**Your answer:** UUIDs are generated client-side, so I can create the order ID before the database insert. This is important for the ingestion engine where I need to reference the order ID when creating events in the same transaction. It also prevents ID enumeration attacks on the API and makes multi-region replication easier in the future.

### JSONB for Metadata — "Isn't that a schema-less anti-pattern?"

**Your answer:** Only the *flexible* data goes in JSONB — vendor-specific fields that differ by source, agent flags that evolve as the agent system matures, and variant info that varies by product type. The *structural* data (amounts, timestamps, foreign keys, enums) is in typed columns. This is intentional: I can add a new agent flag without a migration, but I can't accidentally store a string where a Decimal should be.

### Indexes

- `(source_channel, external_order_id)` — for dedup lookups and "show me all Shopify orders" queries
- `status` — for agent queries like "all orders in REQUIRES_REVIEW"
- `(exception_type, resolved)` — for the `/agent/exceptions` endpoint (unresolved exceptions)
- `created_at` on events — for chronological timeline queries

### Decimal(12,2) — "Why not Float?"

**Your answer:** "Shopify sends `'74.99'` as a string. If I convert through `float('74.99')`, I get `74.98999999999999` due to IEEE 754 representation. `Decimal('74.99')` preserves the exact value. For a financial system, floating-point rounding errors are unacceptable — a 1 paisa discrepancy in an order total could flag a false data discrepancy."

---

## SECTION 4: Architecture Deep Dive

### The Adapter Pattern — The Core Architecture

**What it does:** Every source system implements `OrderAdapter` with three methods:
1. `validate_payload(raw_bytes, headers)` — HMAC check, schema validation
2. `transform(raw_bytes) -> UnifiedOrderCreate` — source-to-domain mapping
3. `acknowledge(order_id)` — confirm receipt to source

**Why this abstraction level:** "I could have gone simpler (just a transform function per source) or more complex (factory pattern, plugin registry). The three-method interface hits the sweet spot: validation is source-specific (HMAC for Shopify, SNS signature for Amazon, XML schema for 3PL), transformation is source-specific, and acknowledgement varies (Shopify wants a 200 response, a 3PL might want a status file dropped on FTP)."

**Adding a new source:** "To add WooCommerce, I create `src/adapters/woocommerce/` with adapter.py, schemas.py, transformer.py. Register it in `main.py` lifespan. Zero changes to the domain, engine, or agent layer."

### The Ingestion Engine — The Orchestrator

The engine's `ingest()` method is the most important code path. Walk through it:

1. **Compute SHA-256 checksum** of raw bytes
2. **Persist raw ingest** — the raw payload is saved first so we never lose data
3. **Dedup check** — query `raw_ingests` by checksum to detect replayed webhooks
4. **Log INGESTION_STARTED event** with correlation_id
5. **Validate** — call adapter's validate, log VALIDATION_PASSED or VALIDATION_FAILED
6. **Transform** — call adapter's transform, log TRANSFORMATION_COMPLETED or FAILED
7. **Persist order** — create UnifiedOrder with line items
8. **Link** raw ingest to order
9. **Log INGESTION_COMPLETED**
10. **Commit** the entire transaction

**If any step fails:** The session rolls back. The webhook endpoint catches all exceptions and returns 200 anyway (Shopify requirement). The error is logged as an OrderEvent.

**Key design choice:** "The engine never calls `session.commit()` until step 10. All the intermediate steps use `session.flush()` (via the OrderService). This means if step 6 fails, steps 2-5 are rolled back atomically. In production, I'd use a separate connection pool for raw ingest to guarantee durability even on rollback — I documented this tradeoff in the design doc."

### The Agent Layer — The Differentiator

**Why it matters:** "Confluxe's evaluation criteria list 'agent-ready design' as #3. This isn't just a CRUD API — it's a system where an AI agent can call `GET /agent/exceptions` and get everything it needs to understand and resolve a problem in a single response."

**What 'enriched' means:** Each exception response includes:
- The exception itself (type, severity, title, detail)
- The order it belongs to (status, amounts, customer)
- The full event timeline (chronological list of everything that happened)
- The raw payload that caused it
- A `suggested_action` (e.g., "retry_with_backoff" for rate limits)
- Computed metadata (time since created, retry count, is_retryable flag)

**The confidence_score pattern:** "During transformation, if the line item total doesn't match the reported subtotal, the transformer doesn't fail — it succeeds but drops the `confidence_score` to 0.8 and sets `requires_review: true`. This is a deliberate design choice: a 50 rupee discrepancy shouldn't block order ingestion, but it should be flagged for investigation."

---

## SECTION 5: Resilience Strategy

### Rate Limiting — Token Bucket with Adaptive Sync

"Shopify allows 2 requests/second with a bucket of 40. My `AsyncTokenBucket` uses lazy refill — on each `acquire()`, it calculates elapsed time and adds tokens proportionally. The `AdaptiveTokenBucket` subclass has a `sync_tokens()` method that reads Shopify's `X-Shopify-Shop-Api-Call-Limit: 32/40` response header and overwrites the local count. This self-corrects for drift — if another app is consuming the same store's budget, my limiter adjusts."

**Why `time.monotonic()`:** "It can't jump backward. `time.time()` can if the system clock is NTP-adjusted. A backward jump would cause the refill calculation to produce negative elapsed time and drain tokens."

**Why release the lock during sleep:** "The `asyncio.Lock` is held only during the refill calculation and token check. If I held it during `asyncio.sleep()`, all other coroutines would serialize behind me, defeating async concurrency."

### Retry — Exponential Backoff with Jitter

Formula: `min(base_delay * 2^attempt + random(0, 1), max_delay)`

"The jitter prevents thundering herd — if 10 webhooks all fail at once, they'll retry at slightly different times instead of all hitting the API simultaneously. The `coro_factory` parameter takes a callable that returns a new coroutine, not a coroutine object, because a coroutine can only be awaited once."

### Idempotency — SHA-256 Checksum

"Every raw payload is checksummed. The `raw_ingests.checksum` column has a unique constraint. If Shopify sends the same webhook twice (which it does — they retry on timeouts), the second attempt is rejected before any processing starts."

### Webhook Durability

"Shopify deletes webhooks after 8 consecutive non-200 responses. My webhook endpoint always returns 200, even on processing failure. The raw payload is already in the database; we can retry later. This is a pragmatic choice: losing a webhook registration is worse than accepting a payload we can't immediately process."

---

## SECTION 6: Implementation Sprints — How and Why

### Sprint 1: Foundation (Steps 0-1)
**What:** Docker, PostgreSQL, SQLAlchemy models, Alembic, config
**Why first:** Everything depends on the database. Can't test adapters without tables.
**Verification:** `docker-compose up --build` starts, `alembic upgrade head` creates tables.

### Sprint 2: Domain Layer (Step 2)
**What:** Pydantic schemas, custom exceptions, OrderService
**Why second:** The adapter and engine need these types to compile. The service layer establishes the pattern of "service never commits."
**Key decision:** `OrderService` methods only `flush()`, never `commit()`. The caller controls transaction boundaries.

### Sprint 3: Adapters (Steps 3 + 6)
**What:** Base ABC, Shopify adapter (full), Amazon + 3PL stubs
**Why together:** The base adapter defines the interface; all three adapters implement it. Building them together ensures the interface works for all three patterns (webhook JSON, webhook JSON with different schema, XML polling).
**Parallelizable:** Amazon stub and 3PL stub have no dependencies on each other.

### Sprint 4: Ingestion Engine + Rate Limiter + Retry (Steps 4-5)
**What:** IngestionEngine, TokenBucketRateLimiter, retry with_retry
**Why together:** The engine is the orchestrator that calls adapters and rate limiter. They're tested together.
**Key decision:** Rate limiter and retry are in `src/ingestion/`, not in the adapters. They're cross-cutting concerns, not vendor-specific.

### Sprint 5: API + Agent Layer (Steps 7-8)
**What:** FastAPI routes, agent service, lifespan wiring
**Why last in code:** Routes are thin — they call the service layer. The service layer needed to exist first.
**Parallelizable:** API routes and agent service have no dependencies on each other.

### Sprint 6: Tests + Seed + Docs (Steps 9-11)
**What:** 119 tests, seed script, design doc, README
**Why last:** Tests need all code to exist. Seed script needs running containers. Design doc needs understanding of what was built.

### Why This Order

"I followed a bottom-up approach: database first, domain second, adapters third, orchestration fourth, API fifth. At every step, the system was runnable and testable. I never had a 'big bang' integration moment."

---

## SECTION 7: Likely Interview Questions + Answers

### Q: "How would you add WooCommerce support?"
A: "Create `src/adapters/woocommerce/` with adapter.py, schemas.py, transformer.py. Implement the three OrderAdapter methods. Register in main.py lifespan. Add a webhook endpoint. Zero changes to domain, engine, or agent layer. The adapter pattern exists precisely for this."

### Q: "What happens if the database goes down mid-ingestion?"
A: "The webhook endpoint catches all exceptions and returns 200 (for Shopify's sake). The transaction rolls back, so we don't have a partial order in the database. The raw payload may or may not have been committed depending on timing. In production, I'd add a dead-letter queue — failed payloads go to SQS, a consumer replays them when the database is back."

### Q: "Why not use Celery for background processing?"
A: "The assignment explicitly says not to. But more importantly, at Confluxe's current scale (onboarding their first few brands), Celery adds operational complexity (Redis/RabbitMQ, worker processes, monitoring) without proportional benefit. The asyncio retry with in-memory queue handles the current load. I'd add Celery/SQS when we hit multi-tenant with 50+ brands."

### Q: "How would you handle multi-tenant?"
A: "Add a `tenant_id` column to all tables. Scope all queries with a tenant filter. Store tenant credentials (Shopify API key, Amazon access token) in a separate `tenants` table. The adapter pattern already isolates channel logic; tenant isolation is orthogonal — it's a query filter, not an architecture change."

### Q: "Why event-sourcing-lite instead of full event sourcing?"
A: "Full event sourcing means the events ARE the source of truth — you reconstruct current state by replaying events. That requires an event store, projections, and eventually a CQRS pattern. For this system, the order table IS the source of truth. Events are an audit trail. The benefit (full reconstructability) doesn't justify the complexity at this stage."

### Q: "What's the biggest tradeoff you made?"
A: "Raw ingest durability. Ideally, the raw payload is committed in a completely separate database connection, so it survives even if the main transaction rolls back. In the implementation, I use the same session for simplicity — this means a database crash during processing could lose the raw payload. I mitigated this at the API layer: the webhook always returns 200, and Shopify will retry. In production, I'd use a NullPool connection or a separate message queue for raw payload persistence."

### Q: "Walk me through what happens when a Shopify order comes in."
A: (Walk through the 10 steps of IngestionEngine.ingest() — this is your showcase moment. Hit HMAC verification, Decimal conversion, data discrepancy detection, agent flags, event creation at every step.)

### Q: "How does the agent know what to do with an exception?"
A: "Every exception type maps to a `suggested_action` in the `SUGGESTED_ACTIONS` dict. Rate limit hit → retry_with_backoff. Data discrepancy → compare_source_and_unified_data. The enriched response includes `is_retryable`, `retry_count`, and `time_since_created_hours` so the agent can make decisions like 'this has been retried 3 times in 2 hours, escalate to human.'"

### Q: "What would you monitor in production?"
A: "Four things: (1) Exception count by type — spike in RATE_LIMIT_HIT means we're hitting Shopify too hard. (2) Ingestion latency p99 — how long from webhook receipt to order persisted. (3) Raw ingest failure rate — if this goes above 0, we're losing data. (4) Agent exceptions older than SLA threshold — unresolved exceptions should page."

### Q: "Why PostgreSQL 16 specifically?"
A: "16 is the current stable release with the best JSONB performance and parallel query improvements. The alpine variant keeps the Docker image small. No specific 16-only features are used — 15 would work too."

---

## SECTION 8: Things to Proactively Mention

1. **"I use Decimal, never float, for all monetary values"** — shows you understand financial data
2. **"The webhook always returns 200"** — shows you understand Shopify's retry behavior
3. **"expire_on_commit=False is mandatory for async SQLAlchemy"** — shows you've hit real async pitfalls
4. **"The adapter pattern means adding a source is O(1) to the existing codebase"** — shows scalability thinking
5. **"The agent layer was designed for machine consumption, not human consumption"** — shows you understand the evaluation criteria
6. **"I store raw payloads before processing so I can replay if transformation logic has a bug"** — shows operational maturity

---

## SECTION 9: Confluxe-Specific Context

- **Confluxe is pre-seed, Bangalore, fashion/lifestyle brands entering India**
- **Phase 1 is about onboarding global brands to the Indian market**
- **They care about pragmatism** — the #4 criterion. Don't over-architect.
- **Indian context shows in the fixtures** — INR currency, Bangalore addresses, Razorpay gateway, IGST tax, DTDC/BlueDart carriers
- **"Agent-ready" is their differentiator** — they want AI agents to handle exception workflows (fulfillment failures, data discrepancies). This is not a nice-to-have; it's core to their product vision.
