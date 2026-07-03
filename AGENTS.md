# Agent Guide

This repository is a FastAPI order-ingestion service. Use this file as the
repo-level operating manual for coding agents.

## Architecture Map

```
Source systems
  - Shopify JSON webhooks
  - Amazon JSON webhooks, currently mostly stubbed
  - Legacy 3PL XML files dropped into watch_dir/incoming

src/api/
  - webhooks.py accepts source payloads
  - orders.py exposes order reads
  - agent.py exposes agent-facing exception and context endpoints

src/adapters/
  - base.py defines the OrderAdapter interface
  - shopify/, amazon/, legacy_3pl/ validate and transform source payloads

src/ingestion/
  - engine.py runs raw persistence, duplicate detection, validation,
    transformation, order persistence, raw ingest linking, and event creation
  - retry.py and rate_limiter.py contain reusable resilience helpers

src/domain/
  - models.py owns SQLAlchemy tables and relationships
  - enums.py owns source, status, event, severity, and exception enums
  - schemas.py owns domain Pydantic models
  - service.py owns order, raw ingest, and event persistence helpers

src/agent/
  - schemas.py owns agent response payloads and suggested-action mappings
  - service.py enriches exceptions and order context for agent reasoning
```

FastAPI wiring lives in `src/main.py`. The app registers adapters, starts the
legacy 3PL directory poller, and attaches `IngestionEngine`, `OrderService`, and
`AgentService` to `app.state`.

## Key Commands

Run the app and PostgreSQL:

```bash
docker-compose up --build
```

Run the test suite inside the app container:

```bash
docker-compose exec app pytest -q
```

Run tests from a local Python environment with dependencies installed:

```bash
pytest -q
```

Apply database migrations manually if needed:

```bash
alembic upgrade head
```

Exercise the main local surfaces:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/orders/
curl http://localhost:8000/agent/exceptions
curl http://localhost:8000/agent/summary
```

## Data Invariants

- Preserve raw-ingest durability. Every inbound payload must be represented in
  `raw_ingests` before validation or transformation can discard information.
  Duplicate detection is based on the SHA-256 checksum of the raw bytes.
- Keep raw payloads replayable. Do not parse and reserialize a payload before
  storing it, and do not drop original headers before adapter validation when
  they affect authenticity, such as Shopify HMAC validation.
- Keep the event audit trail complete. Important lifecycle transitions and all
  actionable exceptions must create `order_events` rows with meaningful
  `event_type`, `source`, `severity`, `title`, optional `detail`, and
  `exception_type` when applicable.
- Keep exception resolution auditable. Resolving an exception must mark the
  original event resolved and create an `EXCEPTION_RESOLVED` event.
- Keep agent context self-contained. `/agent` responses should include enough
  order summary, event timeline, raw-ingest metadata, open exceptions, and
  computed metadata for an agent to reason without extra database access.
- `OrderService` methods do not own commits. Callers own transaction
  boundaries, and tests rely on that separation.

## Agent API Surface

- `GET /agent/exceptions`
  - Lists unresolved exception events enriched with order context.
  - Supports `severity`, `exception_type`, `source_channel`, `limit`, and
    `offset` query parameters.
  - Response items are `EnrichedExceptionView` objects from
    `src/agent/schemas.py`.
- `GET /agent/orders/{order_id}/context`
  - Returns `OrderContextView` with line items, event timeline, raw ingest
    metadata, open exceptions, and computed metadata.
- `GET /agent/summary`
  - Returns aggregate counts for unresolved exceptions.
- `POST /agent/exceptions/{exception_id}/resolve`
  - Body: `{"resolved_by": "...", "resolution_notes": "..."}`.
  - Marks the exception event resolved and emits a resolution event.

When changing this API, update `src/agent/schemas.py`, `src/agent/service.py`,
and the focused tests in `tests/test_agent_service.py` and
`tests/test_api_agent.py`.

## Do Not Break

- Do not make Shopify webhooks fail closed for normal validation or processing
  errors. The endpoint intentionally returns HTTP 200 so Shopify keeps delivery
  active while failures remain inspectable.
- Do not read or transform webhook JSON before the raw body is available to the
  adapter. The raw bytes are required for checksum and HMAC-sensitive flows.
- Do not bypass adapter validation. Source-specific validation and
  transformation belong behind `OrderAdapter`.
- Do not remove eager loading of `line_items`, `events`, and `raw_ingests` from
  order reads unless agent-context tests prove the replacement behavior.
- Do not add new exception types without updating suggested actions and agent
  tests.
- Do not change enum string values casually. They are API and database-facing
  values.
- Do not introduce commits inside service helper methods that currently only
  flush. Preserve caller-controlled transactions.
- Do not add schema-affecting model changes without an Alembic migration.
- Keep tests aligned with the existing style: async pytest, in-memory SQLite
  compatibility, and API tests through `httpx.AsyncClient` with ASGI transport.
