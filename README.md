# Real-time Event Ingestion & Data Quality Engine

[![CI](https://github.com/ptkguedes/data-quality-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/ptkguedes/data-quality-engine/actions/workflows/ci.yml)

> Documentação completa em português: [README.pt-BR.md](README.pt-BR.md).
> License: [MIT](LICENSE) © 2026 Patrick Guedes de Melo.

## Recruiter summary

A portfolio ingestion API. Every JSON event is adjudicated, and none is dropped silently. Approved events, sanitized or not, go to PostgreSQL table `valid_events`. Rejected events go to the dead-letter table `invalid_events` with the exact reasons.

**What it does.** `POST /api/v1/events` accepts one JSON object or an array of objects. Schema rules run first, then data-quality rules (ranges, negative values, timestamps in the future or too old, duplicate ids, over-long strings). Severity decides the route: a `WARNING` sanitizes the event (clamp, truncate, or trim) and keeps it valid; an `ERROR` sends the original body to the dead-letter table. A readable body always gets `202 Accepted`, including a batch that is entirely rejected. A failed database write becomes `503` with a `trace_id`.

**Stack.** Python 3.12, FastAPI, Clean Architecture (`api → services → domain ← infrastructure`; `domain` imports none of the other layers), async SQLAlchemy + asyncpg, PostgreSQL 15, OpenTelemetry traces exported over OTLP/gRPC to Jaeger.

**Run.** Docker Compose is the supported path. It starts the API, PostgreSQL 15, and Jaeger, and creates the tables on startup:

```bash
docker compose up --build
```

| Service | URL |
|---|---|
| Swagger UI | http://localhost:8000/docs |
| Health | http://localhost:8000/health |
| Readiness | http://localhost:8000/health/ready |
| Jaeger UI | http://localhost:16686 |

**Tests and CI.** The tree has **82 test functions**. `python -m pytest` collects **85** cases because `test_top_level_scalar_is_rejected_with_400` is parametrized over four top-level scalars (string, number, boolean, `null`). Running that command in this checkout reported `85 passed`. Tests use in-memory SQLite (`sqlite+aiosqlite`) and set `OTEL_SDK_DISABLED=true`; they do not start PostgreSQL, Jaeger, or Docker. GitHub Actions (`.github/workflows/ci.yml`) installs `requirements.txt` and `requirements-dev.txt` and runs `python -m pytest` on Python 3.12 for every `push` and `pull_request`. The workflow does not run a linter: the repository has no lint configuration.

**Design decisions worth reading.**

- **D2 — manual body parsing.** The route calls `await request.json()` and does not declare a Pydantic body. A declared body would make FastAPI answer `422` before the event reached `invalid_events`.
- **D4 — `202 Accepted` for every readable body.** Rejection is a business outcome recorded in the response, including when the whole batch is rejected.
- **D5 — `create_all` at startup, no Alembic.** `docker compose up` produces the schema with zero manual steps. A production deploy would switch to versioned migrations.
- **D10 — in-process, transactional dedup window.** An LRU of recent `event_id`s. It is a cheap sanity check. It is not a distributed guarantee, and a restart clears it.
- **D19 — instrumentation in two steps.** FastAPI is instrumented in the app factory; SQLAlchemy is instrumented in the lifespan, where the engine exists. Calling `FastAPIInstrumentor` inside the lifespan raises "Cannot add middleware after an application has started".

**What is real, and what is simulated.** The Compose stack runs real processes: this FastAPI app, `postgres:15-alpine`, and `jaegertracing/all-in-one:1.62.0`. Traces are real OTLP spans when the exporter can reach Jaeger.

These parts are simulated or local-only:

- There is no upstream producer. The "real-time" contract is the API. The sensor payloads in the examples are hand-written JSON you POST yourself.
- Tests stand in for PostgreSQL with in-memory SQLite. JSONB columns fall back to JSON on SQLite (`app/domain/models.py`).
- Duplicate detection is process memory, not a shared store and not a database unique constraint.
- Schema creation is `Base.metadata.create_all`. There is no migration history.
- Authentication, authorization, and rate limiting are not implemented.
- Metric instruments (`dq.events.processed`, `dq.validation.duration_ms`) are updated in process. OTLP metric export is off (`OTEL_METRICS_ENABLED=false`) because this Jaeger image ingests traces and answers `UNIMPLEMENTED` on the OTLP metrics service.
- `POSTGRES_PASSWORD` defaults to `dq`. That credential is for local Docker only.
- No Jaeger screenshot is in the repository. The Observability section has a TODO placeholder for one.

Violation `message` strings in the API are Portuguese, as written in `app/services/data_quality.py`. The examples below keep those strings.

---

## Architecture

Clean Architecture with a strict dependency direction: `api → services → domain ← infrastructure`. `domain` is the pure core. It does not import `app.api`, `app.services`, or `app.infrastructure`.

| Layer | Folder | Responsibility | Constraint |
|---|---|---|---|
| API | `app/api/` | Routes, body parsing, dependency injection, HTTP status mapping | The **only** layer that uses FastAPI HTTP primitives (`APIRouter`, `Request`, `Depends`, `HTTPException`) |
| Services | `app/services/` | `DataQualityEngine` (rule catalog) and `IngestionService` (validate, then persist) | Does not import `fastapi` |
| Domain | `app/domain/` | Enums, errors, Pydantic v2 schemas, ORM models, rule value objects | Does not import `app.api`, `app.services`, or `app.infrastructure` |
| Infrastructure | `app/infrastructure/` | Async engine/session, `create_all`, repositories | Depends only on `app.domain` and `app.core` |
| Core | `app/core/` | `Settings` (pydantic-settings), JSON logging, OpenTelemetry | Cross-cutting: it does not import any other `app` layer. `telemetry.py` receives the app instance only to instrument it (`FastAPIInstrumentor`) |

### Layout

```
.
├── app/
│   ├── main.py                      # app factory, lifespan, exception handlers
│   ├── api/
│   │   ├── deps.py                  # database session + service DI
│   │   └── v1/
│   │       ├── router.py            # aggregates the v1 routers
│   │       ├── events.py            # POST /api/v1/events
│   │       └── health.py            # GET /health, GET /health/ready
│   ├── core/
│   │   ├── config.py                # Settings: every engine limit
│   │   ├── logging.py               # JsonFormatter with trace_id/span_id
│   │   └── telemetry.py             # TracerProvider + instrumentors
│   ├── domain/
│   │   ├── enums.py                 # EventStatus, Severity, RejectionReason
│   │   ├── errors.py                # DomainError, PersistenceError
│   │   ├── models.py                # ORM: ValidEvent, InvalidEvent
│   │   ├── rules.py                 # Violation, EvaluationContext, QualityRule
│   │   └── schemas.py               # RawEventPayload, IngestionSummary, ...
│   ├── infrastructure/
│   │   ├── database.py              # async engine, create_all, ping
│   │   └── repositories.py          # ValidEventRepository, InvalidEventRepository
│   └── services/
│       ├── data_quality.py          # engine + every rule class
│       └── ingestion.py             # valid / dead-letter routing
├── tests/                           # pytest suite on in-memory aiosqlite
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── requirements-dev.txt
├── pytest.ini
├── .env.example
├── LICENSE
├── README.md
└── README.pt-BR.md
```

### Ingestion flow

```mermaid
graph TD
    C["Client / event producer"] --> A["FastAPI POST /api/v1/events"]
    A --> P["Manual body parse (object or array) - decision D2"]
    P --> E["DataQualityEngine.validate (span data_quality.validate)"]
    E --> S["Schema-conformance rules (run first)"]
    S --> Q["Quality rules (run when schema produced no ERROR)"]
    Q --> R{"Any violation with Severity.ERROR?"}
    R -->|"No: SUCCESS (WARNING clamps / truncates / trims)"| V["valid_events (sanitized payload + sanitizations column)"]
    R -->|"Yes: REJECTED"| D["Dead letter invalid_events (original raw_payload + rejection_reasons)"]
    V --> RESP["HTTP 202 Accepted with IngestionSummary"]
    D --> RESP
    E --> J["Spans exported via OTLP/gRPC 4317 to Jaeger"]
    V --> J
    D --> J
```

### Layer dependencies

```mermaid
graph TD
    API["app/api (FastAPI: routes, DI, HTTP status)"] --> SVC["app/services (DataQualityEngine, IngestionService)"]
    API --> DOM["app/domain (enums, errors, schemas, ORM, rules)"]
    SVC --> DOM
    INF["app/infrastructure (async engine, repositories)"] --> DOM
    API --> INF
    SVC --> INF
    CORE["app/core (Settings, JSON logging, OpenTelemetry)"]
    API --> CORE
    SVC --> CORE
    INF --> CORE
```

---

## How to run

### Docker (recommended)

```bash
docker compose up --build
```

Three containers start: the API, PostgreSQL 15, and Jaeger all-in-one. The API waits for the database healthcheck `pg_isready` (`depends_on` with `condition: service_healthy`). The API healthcheck calls `/health` through the Python standard library, because `python:3.12-slim` does not include `curl`. `docker compose ps` then shows health for both services that define a check.

The database password is parameterized. `POSTGRES_PASSWORD` defaults to `dq` and is interpolated into the `postgres` service and into the API `DATABASE_URL`. To start with a different password:

```bash
POSTGRES_PASSWORD=your-password docker compose up --build
```

| Service | URL |
|---|---|
| Swagger UI | http://localhost:8000/docs |
| ReDoc | http://localhost:8000/redoc |
| OpenAPI JSON | http://localhost:8000/openapi.json |
| Liveness | http://localhost:8000/health |
| Readiness | http://localhost:8000/health/ready |
| Jaeger UI | http://localhost:16686 |

**There is no migration step.** `valid_events` and `invalid_events` are created at startup by `Base.metadata.create_all` inside the application lifespan (decision D5), so `docker compose up` delivers the schema with no manual command.

Tear everything down, including the data volume:

```bash
docker compose down -v
```

### Local, without Docker

The default `DATABASE_URL` uses the Compose hostname `postgres`. Point it at a PostgreSQL you already have, and disable the OTEL SDK when Jaeger is not running (otherwise the exporter retries an unreachable collector; requests still succeed, see decision D15):

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt -r requirements-dev.txt

OTEL_SDK_DISABLED=true \
  DATABASE_URL=postgresql+asyncpg://dq:dq@localhost:5432/dq \
  .venv/bin/python -m uvicorn app.main:app --reload
```

The repository directory name (`data-quality-engine`) has no space, so a `.venv` inside the checkout is fine. If a checkout path does contain a space, a virtualenv created inside that tree writes shebangs that break the `uvicorn` and `pytest` console scripts. Put the virtualenv outside the tree and invoke `<venv>/bin/python -m uvicorn` and `<venv>/bin/python -m pytest`.

Tests (in-memory SQLite; PostgreSQL and Docker are not required):

```bash
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pytest
```

That is the same install-and-test sequence as `.github/workflows/ci.yml`. `pytest.ini` sets `addopts = -q`.

---

## Examples

The `timestamp` values below use `$(date -u +%Y-%m-%dT%H:%M:%SZ)` on purpose. The engine rejects events older than `RETENTION_WINDOW_DAYS` (30 days) with `TIMESTAMP_TOO_OLD`, so a timestamp pasted from a month ago would fail. The JSON responses are the captures recorded in the original Portuguese README. The `message` text matches the templates in `app/services/data_quality.py`. Those responses were not recaptured for this English version, and there is no Jaeger screenshot in the tree.

### 1. Valid event → `SUCCESS`

```bash
curl -s -X POST http://localhost:8000/api/v1/events \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"7f1f1a3e-6a5a-4d6f-9b1e-2c0a9d4e5f60\",
    \"event_type\": \"sensor.reading\",
    \"source\": \"gateway-01\",
    \"timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
    \"payload\": {\"temperature\": 21.5, \"humidity\": 48.0, \"value\": 100}
  }"
```

`HTTP 202 Accepted`

```json
{
  "total": 1,
  "accepted": 1,
  "rejected": 0,
  "results": [
    {
      "event_id": "7f1f1a3e-6a5a-4d6f-9b1e-2c0a9d4e5f60",
      "status": "SUCCESS",
      "violations": [],
      "sanitizations": []
    }
  ]
}
```

> Use a real UUID in `event_id`. A string that is not a UUID is still accepted, with an `INVALID_EVENT_ID` sanitization at severity `WARNING`.

### 2. Rejected by schema conformance (`source` missing)

The other required fields are present. A body that also omits `event_id` or `timestamp` is rejected for every missing required field at once, not only for `source`.

```bash
curl -s -X POST http://localhost:8000/api/v1/events \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed\",
    \"event_type\": \"sensor.reading\",
    \"timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
    \"payload\": {\"temperature\": 21.5}
  }"
```

`HTTP 202 Accepted`. Rejection is a business result, not a transport error (decision D4). The event is stored in `invalid_events`.

```json
{
  "total": 1,
  "accepted": 0,
  "rejected": 1,
  "results": [
    {
      "event_id": "1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed",
      "status": "REJECTED",
      "violations": [
        {
          "code": "MISSING_REQUIRED_FIELD",
          "field": "source",
          "message": "Campos obrigatorios ausentes ou nulos: source.",
          "severity": "ERROR"
        }
      ],
      "sanitizations": []
    }
  ]
}
```

### 3. Sanitized by a quality rule (`temperature: 150` → `60.0`)

```bash
curl -s -X POST http://localhost:8000/api/v1/events \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"3f2504e0-4f89-11d3-9a0c-0305e82c3301\",
    \"event_type\": \"sensor.reading\",
    \"source\": \"gateway-01\",
    \"timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
    \"payload\": {\"temperature\": 150, \"humidity\": 48.0}
  }"
```

`HTTP 202 Accepted`, status `SUCCESS`, with the sanitization recorded. The value stored in `valid_events.payload` is `60.0` (clamped to `TEMPERATURE_MAX`), and the change is stored in `valid_events.sanitizations`.

```json
{
  "total": 1,
  "accepted": 1,
  "rejected": 0,
  "results": [
    {
      "event_id": "3f2504e0-4f89-11d3-9a0c-0305e82c3301",
      "status": "SUCCESS",
      "violations": [],
      "sanitizations": [
        {
          "code": "TEMPERATURE_OUT_OF_RANGE",
          "field": "payload.temperature",
          "message": "temperature fora da faixa [-90.0, 60.0]; clampado.",
          "severity": "WARNING"
        }
      ]
    }
  ]
}
```

### 4. Rejected by a quality rule (`value: -1`)

```bash
curl -s -X POST http://localhost:8000/api/v1/events \
  -H "Content-Type: application/json" \
  -d "{
    \"event_id\": \"9c5b94b1-35ad-49bb-b118-8e8fc24abf80\",
    \"event_type\": \"billing.metric\",
    \"source\": \"gateway-02\",
    \"timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
    \"payload\": {\"value\": -1}
  }"
```

`HTTP 202 Accepted`

```json
{
  "total": 1,
  "accepted": 0,
  "rejected": 1,
  "results": [
    {
      "event_id": "9c5b94b1-35ad-49bb-b118-8e8fc24abf80",
      "status": "REJECTED",
      "violations": [
        {
          "code": "NEGATIVE_VALUE",
          "field": "payload.value",
          "message": "value deve ser maior ou igual a 0.0.",
          "severity": "ERROR"
        }
      ],
      "sanitizations": []
    }
  ]
}
```

### 5. Batch: one JSON array, same endpoint

There is no `/batch` route. The same endpoint accepts an array, and a batch is `len(items) > 1` (decision D1). The order of `results` matches the array you sent.

```bash
curl -s -X POST http://localhost:8000/api/v1/events \
  -H "Content-Type: application/json" \
  -d "[
    {
      \"event_id\": \"8f1f1a3e-6a5a-4d6f-9b1e-2c0a9d4e5f60\",
      \"event_type\": \"sensor.reading\",
      \"source\": \"gateway-01\",
      \"timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
      \"payload\": {\"temperature\": 21.5, \"humidity\": 48.0, \"value\": 100}
    },
    {
      \"event_id\": \"1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed\",
      \"event_type\": \"sensor.reading\",
      \"timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
      \"payload\": {\"temperature\": 21.5}
    }
  ]"
```

`HTTP 202 Accepted`

```json
{
  "total": 2,
  "accepted": 1,
  "rejected": 1,
  "results": [
    {
      "event_id": "8f1f1a3e-6a5a-4d6f-9b1e-2c0a9d4e5f60",
      "status": "SUCCESS",
      "violations": [],
      "sanitizations": []
    },
    {
      "event_id": "1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed",
      "status": "REJECTED",
      "violations": [
        {
          "code": "MISSING_REQUIRED_FIELD",
          "field": "source",
          "message": "Campos obrigatorios ausentes ou nulos: source.",
          "severity": "ERROR"
        }
      ],
      "sanitizations": []
    }
  ]
}
```

### Health checks

```bash
curl -s http://localhost:8000/health        # 200 {"status":"ok","database":null}
curl -s http://localhost:8000/health/ready  # 200 {"status":"ok","database":"ok"}
```

`/health/ready` runs `SELECT 1` and answers `503` with `{"detail": "Banco de dados indisponivel.", "trace_id": ...}` when the database does not respond. Both endpoints are also mounted at `/api/v1/health` and `/api/v1/health/ready`.

### Status codes

| Status | When |
|---|---|
| `202 Accepted` | Any body that was read as a JSON object or array, including a fully rejected batch |
| `400 Bad Request` | Transport errors only: a body that is not decodable JSON, or a top-level JSON scalar (string, number, boolean, `null`). Details: `"Corpo da requisicao nao e um JSON valido."` or `"O corpo deve ser um objeto JSON ou um array de objetos JSON."` |
| `413 Request Entity Too Large` | The array has more than `MAX_BATCH_SIZE` elements. Nothing is adjudicated or stored. Detail: `"Lote acima do maximo permitido de {limit} eventos por requisicao."` |
| `503 Service Unavailable` | Persistence failure (`PersistenceError`), with `trace_id` in the body. Detail: `"Falha ao persistir o evento; nenhum evento foi descartado em silencio."` |
| `500 Internal Server Error` | Unhandled exception, with `trace_id` in the body. Detail: `"Erro interno inesperado."` |

A **business-invalid** payload is never `422`. It is accepted with `202` and stored in `invalid_events` (decision D2). An array element that is not a JSON object is not `400` either. It goes to the dead letter with code `UNPARSEABLE_ENVELOPE`.

---

## Rule catalog

Schema conformance runs first. If any `ERROR` fires here, quality rules are skipped (decision D9):

| Code | Severity | Check |
|---|---|---|
| `MISSING_REQUIRED_FIELD` | ERROR | `event_id`, `event_type`, `source`, and `timestamp` present and not null |
| `INVALID_EVENT_ID` | ERROR / WARNING | An empty or blank string is ERROR; a non-UUID string is accepted and normalized (WARNING) |
| `INVALID_TIMESTAMP` | ERROR / WARNING | Not parseable as ISO-8601 is ERROR; a timestamp without a timezone is assumed UTC (WARNING) |
| `PAYLOAD_NOT_OBJECT` | ERROR / WARNING | A missing `payload` is sanitized to `{}` (WARNING); any other type is ERROR |
| `ENVELOPE_STRING_TOO_LONG` | WARNING → truncates | `event_id`, `event_type`, and `source` longer than `MAX_ENVELOPE_STRING_LENGTH`, which matches the `String(128)` column width. The engine adjudicates the limit; the database does not |
| `UNKNOWN_FIELD` | ERROR / WARNING | Keys outside the envelope: ERROR when `STRICT_MODE=true`, otherwise moved to `payload._extra` (WARNING) |
| `UNPARSEABLE_ENVELOPE` | ERROR | The element is not an interpretable envelope (for example it is not an object, or `event_type` is not a string) |

Quality rules (all of them run, and every violation is accumulated):

| Code | Severity | Check |
|---|---|---|
| `NON_NUMERIC_METRIC` | ERROR | `temperature` / `humidity` / `value` present but not convertible to a number |
| `TEMPERATURE_OUT_OF_RANGE` | WARNING → clamps | `payload.temperature` within `[TEMPERATURE_MIN, TEMPERATURE_MAX]` |
| `HUMIDITY_OUT_OF_RANGE` | WARNING → clamps | `payload.humidity` within `[HUMIDITY_MIN, HUMIDITY_MAX]` |
| `NEGATIVE_VALUE` | ERROR | `payload.value` must be `>= VALUE_MIN` (default `0.0`) |
| `STRING_TOO_LONG` | WARNING → truncates | Strings at the **first level** of the payload longer than `MAX_STRING_LENGTH`. Strings nested inside objects or lists in the payload are not inspected |
| `UNTRIMMED_STRING` | WARNING → trims | Leading or trailing spaces on `event_type` / `source` |
| `TIMESTAMP_IN_FUTURE` | ERROR | More than `FUTURE_TIMESTAMP_TOLERANCE_SECONDS` ahead of now |
| `TIMESTAMP_TOO_OLD` | ERROR | Older than `RETENTION_WINDOW_DAYS` |
| `DUPLICATE_EVENT_ID` | ERROR | `event_id` already seen in the in-memory dedup window (retry semantics in decision D10) |

**Severity decides routing** (decision D7). `WARNING` mutates the working copy and the event stays valid. `ERROR` sends the event to the dead letter. No rule chooses its own destination.

---

## Inspecting the database

Approved events, with the already sanitized payload and a record of what changed:

```bash
docker compose exec postgres psql -U dq -d dq -c "SELECT id, event_id, event_type, source, event_timestamp, payload, sanitizations, ingested_at, trace_id FROM valid_events ORDER BY id DESC LIMIT 10;"
```

Dead letter / audit, with the **original** body untouched and the rejection reasons:

```bash
docker compose exec postgres psql -U dq -d dq -c "SELECT id, event_id, raw_payload, rejection_reasons, rejected_at, trace_id FROM invalid_events ORDER BY id DESC LIMIT 10;"
```

Counts by rejection code:

```bash
docker compose exec postgres psql -U dq -d dq -c "SELECT r->>'code' AS code, COUNT(*) FROM invalid_events, jsonb_array_elements(rejection_reasons) AS r GROUP BY 1 ORDER BY 2 DESC;"
```

Only events that needed sanitization:

```bash
docker compose exec postgres psql -U dq -d dq -c "SELECT event_id, payload->'temperature' AS temperature, sanitizations FROM valid_events WHERE sanitizations IS NOT NULL ORDER BY id DESC LIMIT 10;"
```

On PostgreSQL, `payload`, `sanitizations`, `raw_payload`, and `rejection_reasons` are `JSONB`. `original` and `applied` (the value before and after a sanitization) are stored in those columns. They do **not** appear in the HTTP body. API `ViolationOut` exposes only `code`, `field`, `message`, and `severity`.

---

## Environment variables

One row per field of `Settings` in `app/core/config.py`. The variable name is the field in `UPPER_SNAKE_CASE`. Values can also come from a `.env` file (see `.env.example`).

| Variable | Description | Default |
|---|---|---|
| `APP_NAME` | Application name, used as the OpenAPI title | `Real-time Event Ingestion & Data Quality Engine` |
| `APP_VERSION` | Version exposed in OpenAPI and the OTel resource | `1.0.0` |
| `ENVIRONMENT` | Logical environment, exported as `deployment.environment` | `local` |
| `DATABASE_URL` | Async SQLAlchemy DSN | `postgresql+asyncpg://dq:dq@postgres:5432/dq` |
| `DB_POOL_SIZE` | Connection pool size | `5` |
| `DB_MAX_OVERFLOW` | Extra connections allowed beyond the pool | `10` |
| `OTEL_SDK_DISABLED` | `true` installs no provider: telemetry fully off | `false` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Destination OTLP/gRPC collector | `http://jaeger:4317` |
| `OTEL_SERVICE_NAME` | `service.name` on traces, used to filter in Jaeger | `data-quality-engine` |
| `OTEL_METRICS_ENABLED` | Installs the `MeterProvider` and exports metrics over OTLP. Off because Jaeger does not ingest metrics | `false` |
| `STRICT_MODE` | `true` turns an unknown envelope key into `ERROR` instead of a sanitization | `false` |
| `FUTURE_TIMESTAMP_TOLERANCE_SECONDS` | Allowed slack for timestamps in the future | `300` |
| `RETENTION_WINDOW_DAYS` | Maximum accepted age of an event, in days | `30` |
| `TEMPERATURE_MIN` | Floor of the `payload.temperature` clamp | `-90.0` |
| `TEMPERATURE_MAX` | Ceiling of the `payload.temperature` clamp | `60.0` |
| `HUMIDITY_MIN` | Floor of the `payload.humidity` clamp | `0.0` |
| `HUMIDITY_MAX` | Ceiling of the `payload.humidity` clamp | `100.0` |
| `VALUE_MIN` | Floor accepted for `payload.value` (below this is `NEGATIVE_VALUE`) | `0.0` |
| `MAX_STRING_LENGTH` | Maximum length of a first-level payload string before truncation | `512` |
| `MAX_ENVELOPE_STRING_LENGTH` | Maximum length of `event_id` / `event_type` / `source`; must match the column `String(128)` | `128` |
| `DEDUP_WINDOW_SIZE` | Number of `event_id`s kept in the dedup LRU | `10000` |
| `MAX_BATCH_SIZE` | Maximum elements accepted in one JSON array (above this, `413`) | `1000` |
| `LOG_LEVEL` | Level of the structured JSON logger | `INFO` |

Every limit the engine uses lives here. Rules do not embed magic numbers.

One variable belongs to `docker-compose.yml`, not to `Settings`:

| Variable | Description | Default |
|---|---|---|
| `POSTGRES_PASSWORD` | PostgreSQL password, also interpolated into the API `DATABASE_URL` | `dq` |

Export `POSTGRES_PASSWORD` (or put it in `.env`) before `docker compose up` when you do not want the known local default.

`MAX_BATCH_SIZE` limits the **number of events** per request, not the number of bytes. In a deployment in front of a proxy, pair it with a body-size limit on that proxy (for example `client_max_body_size 1m` in nginx) so a huge body is refused before it reaches the Python process.

---

## Observability

Instrumentation uses `FastAPIInstrumentor.instrument_app(app)` and `SQLAlchemyInstrumentor().instrument(engine=engine.sync_engine)`, with a `TracerProvider` that exports through `BatchSpanProcessor` and OTLP/gRPC to the configured endpoint. `opentelemetry-instrumentation-asyncpg` is listed in `requirements.txt` and is not called from `app/`.

The two instrumentors run at different times (decision D19). The app instrumentor runs in the **factory** (`create_app`), because it adds an ASGI middleware and Starlette freezes the middleware stack on the first `__call__`, which is the `lifespan` event. The database instrumentor runs **in the lifespan**, where the engine exists. With both in place, one request is one trace: server span `POST /api/v1/events` as the root, `data_quality.validate` and `ingestion.persist_*` as children, and the SQLAlchemy instrumentation spans under those. The original README recorded the database spans in the Jaeger UI as `connect`, `SELECT dq`, and `INSERT dq`.

### Jaeger screenshot

> **TODO:** add a real Jaeger UI screenshot here. None is in this repository, and this section must stay empty until one is captured from a running stack.
>
> Suggested capture, once the stack is running: service `data-quality-engine` (the `OTEL_SERVICE_NAME` default), tag `dq.status=REJECTED`, showing root span `POST /api/v1/events` and child spans `data_quality.validate` (span status ERROR) and `ingestion.persist_invalid`. Save it in the repo (for example `docs/jaeger-rejected-trace.png`) and replace this note with the image. Do not invent the picture.

### Finding a trace in Jaeger

1. Open http://localhost:16686.
2. Under **Service**, pick `OTEL_SERVICE_NAME` — `data-quality-engine` by default.
3. To see only rejected events, filter by tag `dq.status=REJECTED`.
4. Inside the trace, look for these spans:

| Span | Source | What it shows |
|---|---|---|
| `data_quality.validate` | `app/services/data_quality.py` | Adjudication of one event; span status `ERROR` when rejected |
| `ingestion.persist_valid` | `app/services/ingestion.py` | The write to `valid_events` (attributes `db.table`, `event.id`) |
| `ingestion.persist_invalid` | `app/services/ingestion.py` | The write to dead letter `invalid_events` |

Attributes on `data_quality.validate`:

| Attribute | Content |
|---|---|
| `dq.status` | `SUCCESS` or `REJECTED` |
| `dq.violation_count` | Count of `ERROR` violations |
| `dq.sanitization_count` | Count of `WARNING` sanitizations |
| `dq.rules_evaluated` | How many rules actually ran (shows the D9 short-circuit) |
| `dq.violation_codes` | List of rejection codes |
| `event.id` | The event's `event_id`, when present |
| `event.type` | The event's `event_type`, when present |

When an event is rejected, the span also gets the span event `event.rejected`, carrying `dq.violation_codes`.

Instrumented metrics: counter `dq.events.processed` (attribute `dq.status`) and histogram `dq.validation.duration_ms`. **Metric export is off** (`OTEL_METRICS_ENABLED=false`). Jaeger all-in-one ingests traces and answers `UNIMPLEMENTED` on the OTLP metrics service, so pointing metric export at this Jaeger would log an exporter `ERROR` on every interval and deliver no metrics. The engine still updates the instruments. To collect them, point `OTEL_EXPORTER_OTLP_ENDPOINT` at a collector that accepts metrics (an `otel-collector`, for example) and set `OTEL_METRICS_ENABLED=true`.

Logs are one JSON object per line, with `trace_id` and `span_id` of the current span, so a log line can be followed into the trace.

### Turning telemetry off, or running without a collector

`OTEL_SDK_DISABLED=true` installs no provider. That is how the test suite runs. An unreachable collector does not fail a request: SDK setup sits in a `try/except` that only logs a warning, and `BatchSpanProcessor` exports off the request thread (decision D15).

---

## Architecture decisions

- **D1 — One endpoint, a union payload.** `POST /api/v1/events` accepts a JSON object or an array of objects. There is no `/batch`. One contract, one entry point into the engine, and a batch is `len(items) > 1`.
- **D2 — Manual body parsing, no Pydantic body model.** The route receives `Request` and calls `await request.json()`. A declared body, even a permissive one, would return FastAPI's own `422` for a business-invalid payload, and the event would never reach the audit table. The only `400`s are transport errors.
- **D4 — `202 Accepted` for every readable body**, including a batch that is 100% rejected. The request was ingested and adjudicated. Each event's outcome is in the response body. Rejection is a business result.
- **D5 — `create_all` in the lifespan, no Alembic.** The requirement is `docker compose up` with zero manual steps. Alembic would need an entrypoint wrapper or an init container. A real production deploy would switch to Alembic, with versioned, reviewable migrations. Here a simple boot won.
- **D6 — OTLP over gRPC on port 4317.** That is the SDK default and the Jaeger gRPC exporter port, so the Compose `OTEL_EXPORTER_OTLP_ENDPOINT` and the code stay aligned. Jaeger all-in-one receives OTLP natively when `COLLECTOR_OTLP_ENABLED=true`.
- **D10 — In-process dedup, not in the database.** A bounded LRU (`DEDUP_WINDOW_SIZE`) of recent `event_id`s, per worker. It is a cheap sanity check and **not** a distributed guarantee: each process has its own window, and restarting the container clears it. A `SELECT` per event would double the database round-trips.
  The window is **transactional**. An approved `event_id` enters as a *reservation* and is confirmed only after commit. Retry semantics:
  - a **rejected** event does not consume the `event_id` — the corrected version can be resent with the same id;
  - a batch whose persistence failed (`503`) releases its reservations — the retry is accepted, and does not come back as `DUPLICATE_EVENT_ID`;
  - inside the same batch (or across concurrent requests) the reservation already counts: the second copy of the same `event_id` goes to the dead letter;
  - after commit the `event_id` stays consumed while it remains in the window, so an identical resend is rejected as a duplicate.
- **D19 — Instrumentation in two steps.** `configure_telemetry(app, settings)` runs in the app factory, before startup, and `instrument_database(engine, settings)` runs in the lifespan. Calling `FastAPIInstrumentor` from inside the lifespan raises "Cannot add middleware after an application has started". The `try/except` from decision D15 would swallow that exception, and the service would have no server span and no database spans, with each explicit span becoming a one-span orphan trace.
- **D7 — Severity decides routing.** `WARNING` sanitizes and keeps the event valid; `ERROR` sends it to the dead letter. The engine partitions by severity. The rule does not.
- **D12/D13 — A persistence failure becomes `503`, never silence.** Repositories wrap `SQLAlchemyError` in `PersistenceError`, and a handler returns `503` with `trace_id`. That includes the dead-letter write: a request whose audit trail was lost is not reported as success. The request's final `commit` is under the same contract. A flush that succeeds followed by a commit that fails (connection dropped mid-request) is `503`, not `500`.

### Jaeger image tag

The image is pinned to `jaegertracing/all-in-one:1.62.0`, including the patch version. The short alias `1.62` is **not** published: the registry has `1.62.0`, and `docker compose up` pointed at `1.62` would fail the pull. The original Portuguese README records that the full tag was confirmed with a real `docker compose up --build`: the three containers started, Jaeger received OTLP on 4317, and traces showed up in the UI. That run was not repeated for this English version, and no screenshot was saved.

Direct alternatives if the pull fails: `jaegertracing/all-in-one:1.57` (that repository still publishes the short alias) or `jaegertracing/all-in-one:latest`. The requirement is a version that accepts OTLP natively — 1.35 or newer.

---

## Stack

Versions are the pins in `requirements.txt`, `requirements-dev.txt`, `Dockerfile`, and `docker-compose.yml`.

| Component | Version |
|---|---|
| Python | 3.12 (`python:3.12-slim` in the image; CI uses 3.12) |
| FastAPI | 0.115.6 |
| Uvicorn | 0.34.0 |
| Pydantic | 2.10.4 |
| pydantic-settings | 2.7.0 |
| SQLAlchemy | 2.0.36 (async) + asyncpg 0.30.0 |
| PostgreSQL | 15 (`postgres:15-alpine`) |
| OpenTelemetry | API/SDK 1.29.0, instrumentations 0.50b0 |
| Jaeger | all-in-one 1.62.0 |
| pytest | 8.3.4 + pytest-asyncio 0.25.0 |
| httpx | 0.28.1 (test client) |
| aiosqlite | 0.20.0 (in-memory tests) |

## Tests, counted

| File | Collected cases |
|---|---|
| `tests/test_api_events.py` | 21 |
| `tests/test_data_quality.py` | 36 |
| `tests/test_domain.py` | 6 |
| `tests/test_ingestion.py` | 12 |
| `tests/test_repositories.py` | 6 |
| `tests/test_telemetry.py` | 4 |
| **Total** | **85** (`82` functions; the API scalar-body test contributes 4 cases) |

```bash
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pytest
```
