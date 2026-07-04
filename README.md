# Universal Order Ingestion Service

Multi-source order ingestion service that normalizes orders from Shopify, eBay, Amazon, and legacy 3PL systems into a unified domain model. Includes an agent-ready query layer for AI-driven exception triage with enriched context, suggested actions, and resolution tracking.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) (20.10+)
- [Docker Compose](https://docs.docker.com/compose/install/) (v2+)

No local Python installation is required. Everything runs in containers.

## Quick Start

```bash
# Clone and start services (PostgreSQL + FastAPI app)
docker-compose up --build

# The app runs migrations automatically on startup.
# API is available at http://localhost:8000
```

The service will be running with:
- **FastAPI app** on port 8000
- **PostgreSQL** on port 5432
- **Directory poller** watching `./watch_dir/incoming/` for XML files every 30 seconds

## Testing the API

### Health Check

```bash
curl http://localhost:8000/health
```

Response:
```json
{
  "status": "healthy",
  "database": "healthy",
  "adapters": {
    "shopify": "active",
    "amazon": "stubbed",
    "ebay": "active",
    "legacy_3pl": "stubbed"
  }
}
```

### Send a Shopify Webhook

```bash
curl -X POST http://localhost:8000/webhooks/shopify/orders \
  -H "Content-Type: application/json" \
  -d @fixtures/shopify_order.json
```

Response:
```json
{
  "status": "accepted",
  "order_id": "a1b2c3d4-..."
}
```

### Send an eBay Webhook

```bash
curl -X POST http://localhost:8000/webhooks/ebay/orders \
  -H "Content-Type: application/json" \
  -d @fixtures/ebay_order.json
```

Response:
```json
{
  "status": "accepted",
  "order_id": "a1b2c3d4-..."
}
```

### List Orders

```bash
# All orders
curl http://localhost:8000/orders/

# Filter by source channel: shopify, ebay, amazon, legacy_3pl
curl "http://localhost:8000/orders/?source_channel=shopify"

# Filter by status
curl "http://localhost:8000/orders/?status=received"
```

### Get a Single Order

```bash
curl http://localhost:8000/orders/{order_id}
```

### Get Agent Exceptions

```bash
# All open exceptions
curl http://localhost:8000/agent/exceptions

# Filter by severity
curl "http://localhost:8000/agent/exceptions?severity=error"

# Filter by exception type
curl "http://localhost:8000/agent/exceptions?exception_type=rate_limit_hit"

# Filter by source channel: shopify, ebay, amazon, legacy_3pl
curl "http://localhost:8000/agent/exceptions?source_channel=shopify"
```

### Get Agent Work Items

```bash
# Compact work queue
curl "http://localhost:8000/agent/work-items"

# Filter the queue before pagination
curl "http://localhost:8000/agent/work-items?source_channel=shopify&severity=error&limit=10"
```

Work items support `severity`, `exception_type`, and `source_channel` filters plus cursor pagination. Filtering is applied before `limit`, so a filtered queue page is not emptied by newer work from other channels.

### Get Agent Summary

```bash
curl http://localhost:8000/agent/summary
```

Response:
```json
{
  "total_open": 2,
  "by_severity": {"error": 1, "warning": 1},
  "by_exception_type": {"rate_limit_hit": 1, "data_discrepancy": 1},
  "by_channel": {"shopify": 2},
  "oldest_unresolved_at": "2026-04-01T09:00:00Z"
}
```

`by_channel` uses the linked order `source_channel` when present, then falls
back to event `source_channel` or `adapter_name` metadata.

### Get Order Context (for Agent Reasoning)

```bash
curl http://localhost:8000/agent/orders/{order_id}/context
```

Returns the complete order with line items, event timeline, raw ingests, open exceptions, and computed metadata -- everything an AI agent needs in a single call.

### Get Sectioned Order Context v2

```bash
curl "http://localhost:8000/agent/orders/{order_id}/context-v2?sections=summary,raw,diff"
```

Returns a redacted, section-selectable agent context. Supported sections are `summary`, `timeline`, `exceptions`, `raw`, and `diff`. The `raw` section exposes payload digests, byte sizes, and redacted previews instead of full raw payloads. The `diff` section compares source payload values against the normalized order fields when a linked raw payload can be parsed.

### Resolve an Exception

```bash
curl -X POST http://localhost:8000/agent/exceptions/{exception_id}/resolve \
  -H "Content-Type: application/json" \
  -d '{"resolved_by": "agent", "resolution_notes": "Retried successfully after backoff"}'
```

Response:
```json
{
  "status": "resolved",
  "event_id": "original-exception-event-id",
  "exception_id": "original-exception-event-id",
  "resolution_event_id": "resolution-audit-event-id",
  "already_resolved": false
}
```

Resolve calls are idempotent. Repeating the request for an already resolved exception returns `already_resolved: true` and does not create another `exception_resolved` audit event.

### MCP Order Tools

Run the local MCP server over stdio:

```bash
python3 -m src.agent.mcp_server
```

It exposes typed tools for the same agent workflow:

- `list_work_items`
- `get_order_context`
- `resolve_exception`
- `retry_ingest`
- `get_exception_summary`

The `list_work_items` MCP tool accepts the same `severity`, `exception_type`, and `source_channel` filters as the HTTP work queue. The `get_order_context` MCP tool returns the redacted context-v2 shape by default, including section selection, raw payload digests, source-vs-normalized diffs, and next-step hints.

## Running Tests

```bash
docker-compose exec app pytest -v
```

## Project Structure

```
.
├── docker-compose.yml          # PostgreSQL + app service definition
├── Dockerfile                  # Python 3.11-slim container
├── alembic/                    # Database migrations
├── fixtures/                   # Sample payloads for testing
│   ├── shopify_order.json
│   ├── shopify_order_fulfilled.json
│   ├── amazon_order.json
│   ├── ebay_order.json
│   └── legacy_3pl_order.xml
├── watch_dir/                  # FTP polling simulation
│   ├── incoming/               # Drop XML files here
│   ├── processed/              # Successfully ingested files
│   └── failed/                 # Files that failed processing
├── src/
│   ├── main.py                 # FastAPI app, lifespan, wiring
│   ├── config.py               # Pydantic settings (env vars)
│   ├── database.py             # SQLAlchemy async engine + session
│   ├── adapters/
│   │   ├── base.py             # OrderAdapter ABC
│   │   ├── shopify/
│   │   │   ├── adapter.py      # HMAC validation, Pydantic schema check
│   │   │   ├── transformer.py  # Shopify -> UnifiedOrder with confidence scoring
│   │   │   ├── client.py       # Async Shopify REST client with rate limiting
│   │   │   └── schemas.py      # Shopify webhook Pydantic models
│   │   ├── amazon/
│   │   │   ├── adapter.py      # SP-API adapter (stubbed transform)
│   │   │   ├── transformer.py  # Amazon -> UnifiedOrder transform
│   │   │   └── schemas.py      # Amazon order Pydantic models
│   │   ├── ebay/
│   │   │   ├── adapter.py      # Webhook validation and wrapper extraction
│   │   │   ├── transformer.py  # eBay -> UnifiedOrder with confidence scoring
│   │   │   └── schemas.py      # eBay order Pydantic models
│   │   └── legacy_3pl/
│   │       ├── adapter.py      # XML validation + parsing
│   │       ├── transformer.py  # 3PL XML -> UnifiedOrder transform
│   │       ├── poller.py       # Directory watcher (async loop)
│   │       └── schemas.py      # 3PL order Pydantic models
│   ├── ingestion/
│   │   ├── engine.py           # Orchestration: raw -> dedup -> validate -> transform -> persist
│   │   ├── rate_limiter.py     # Token bucket with adaptive sync
│   │   └── retry.py            # Exponential backoff + full jitter, per-attempt timeout
│   ├── domain/
│   │   ├── models.py           # SQLAlchemy models (UnifiedOrder, OrderEvent, RawIngest)
│   │   ├── enums.py            # SourceChannel, OrderStatus, EventType, ExceptionType, etc.
│   │   ├── schemas.py          # Pydantic create/read schemas
│   │   ├── service.py          # OrderService (CRUD, queries)
│   │   └── exceptions.py       # Domain exceptions
│   ├── agent/
│   │   ├── service.py          # AgentService (enriched exceptions, order context, resolution)
│   │   ├── mcp_server.py       # MCP order tools for agent workflows
│   │   └── schemas.py          # Agent response models + SUGGESTED_ACTIONS mapping
│   └── api/
│       ├── health.py           # GET /health
│       ├── webhooks.py         # POST /webhooks/shopify/orders, /webhooks/amazon/orders, /webhooks/ebay/orders
│       ├── orders.py           # GET /orders/, GET /orders/{id}
│       └── agent.py            # GET /agent/exceptions, /agent/summary, /agent/orders/{id}/context
└── tests/
```

## Architecture

See [design_doc.md](design_doc.md) for detailed architecture decisions, resilience strategy, and the agent-ready design philosophy.

## FTP Polling Simulation

The legacy 3PL adapter uses a directory poller that watches `./watch_dir/incoming/` for XML files. To simulate an FTP file drop:

```bash
# Copy the sample XML fixture into the watch directory
cp fixtures/legacy_3pl_order.xml watch_dir/incoming/

# The poller checks every 30 seconds (configurable via POLL_INTERVAL_SECONDS).
# After processing:
#   - Success: file moves to watch_dir/processed/
#   - Failure: file moves to watch_dir/failed/
```

If running inside Docker, the `watch_dir/` volume is mounted from the host, so you can drop files from your local filesystem.

## Configuration

All configuration is via environment variables (see `docker-compose.yml` for defaults):

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://confluxe:confluxe@db:5432/order_ingestion` | Async PostgreSQL connection string |
| `SHOPIFY_WEBHOOK_SECRET` | `""` | HMAC-SHA256 secret for webhook verification |
| `SHOPIFY_API_KEY` | `""` | Shopify Admin API access token |
| `SHOPIFY_API_VERSION` | `2024-01` | Shopify REST Admin API version |
| `SHOPIFY_SHOP_DOMAIN` | `""` | Shopify shop domain (e.g. `store.myshopify.com`) |
| `SHOPIFY_RATE_LIMIT_RATE` | `2.0` | Token bucket refill rate (tokens/sec) |
| `SHOPIFY_RATE_LIMIT_CAPACITY` | `40` | Token bucket max capacity |
| `WATCH_DIR` | `./watch_dir/incoming` | Directory to poll for 3PL XML files |
| `POLL_INTERVAL_SECONDS` | `30` | How often to check for new XML files |
| `RETRY_MAX_ATTEMPTS` | `5` | Max retry attempts for failed operations |
| `RETRY_BASE_DELAY` | `1.0` | Base delay in seconds for exponential backoff |
| `RETRY_MAX_DELAY` | `60.0` | Maximum delay cap in seconds |
| `LOG_LEVEL` | `INFO` | Python logging level |
