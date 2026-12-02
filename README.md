# Imperion — Multi-Tenant Event Ingestion, AI Lead Qualification & Dual-Write CRM Sync

FastAPI + async SQLAlchemy 2.0 + PostgreSQL RLS + Celery/Redis + transactional outbox.
Design: `ARCHITECTURE.md` · AI usage & critique log: `AI_WORKFLOW.md`.

## Prerequisites
Docker + Docker Compose v2. Nothing else (LLM and CRM are local mock containers; no API key needed).

## Clean-start verification (reviewer flow)
```bash
cp .env.example .env
docker compose up --build -d          # postgres, redis, mock_services, migrate (one-shot), api, worker, beat
docker compose exec api pytest -v     # waits up to 120 s for /health/ready, then runs unit + integration
```
Migrations run automatically via the one-shot `migrate` service (`alembic upgrade head`, as the schema owner).
Manual: `docker compose run --rm migrate`. The app never calls `create_all()`.

Expected: `99 passed` (42 unit + 57 integration), ~2 min. See ARCHITECTURE.md §11 for how the evidence was produced.

## Trigger a sample webhook
```bash
# 1. create a tenant (owner credentials; there is intentionally no public tenant-creation API)
docker compose exec postgres psql -U imperion -d imperion_leads -c \
 "INSERT INTO tenants (slug,name,webhook_secret,api_key_hash,crm_webhook_url)
  VALUES ('acme','Acme','whsec_local_demo', encode(sha256('acme-api-key'::bytea),'hex'),
          'http://mock_services:8001/mock-crm/leads');"

# 2. send a signed lead
BODY='{"external_lead_id":"lead-1","name":"Ann","company":"Acme","email":"ann@example.test","message":"Need pricing"}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac 'whsec_local_demo' | awk '{print $NF}')
curl -i -X POST localhost:8000/v1/webhooks/acme/leads -H "X-Imperion-Signature: $SIG" \
     -H 'Content-Type: application/json' -H 'X-Correlation-ID: demo-1' -d "$BODY"      # 202 accepted
# repeat the same curl -> 200 {"status":"duplicate"}; bad signature -> 401

# 3. read it back (tenant API key)
curl -s localhost:8000/v1/leads -H 'X-API-Key: acme-api-key'
curl -s localhost:8000/health/ready
```
Within a few seconds the lead goes INGESTED → DISPATCH_PENDING → DISPATCHED (the mock CRM returns 503 for the first two attempts per delivery id by design).

## API
| Method/Path | Auth | Notes |
|---|---|---|
| `POST /v1/webhooks/{slug}/leads` | `X-Imperion-Signature` (HMAC-SHA256 of raw body, optional `sha256=` prefix) | `202` new, `200` duplicate, `401` bad/missing sig, `400/422` bad body. Optional `X-Idempotency-Key`, `X-Correlation-ID` |
| `GET /v1/leads?status=&tier=&limit=&cursor=` | `X-API-Key` | keyset pagination |
| `GET /v1/leads/{id}` | `X-API-Key` | `404` for other tenants' ids |
| `POST /v1/leads/{id}/replay` | `X-API-Key` | `202`; `409` if no FAILED delivery; `404` cross-tenant |
| `GET /health/ready` | none | Postgres + Redis + live Celery worker, else `503` |

## Configuration
All keys in `.env.example`. `LLM_PROVIDER=openai` + `OPENAI_API_KEY` enables a real provider (**not exercised by any test**).

## Running tests without Docker
Requires reachable Postgres 15+, Redis, the mock service (`uvicorn main:app --port 8001` in `mock_services/`), a worker
(`DB_NULL_POOL=true celery -A app.celery_app worker`) and `alembic upgrade head`; point `.env` at them. Then `pytest -v`.
Edge latency: `python -m scripts.measure_edge_latency 300 http://localhost:8000`.
