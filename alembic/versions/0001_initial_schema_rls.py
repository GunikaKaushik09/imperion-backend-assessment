"""Initial schema, runtime role, Row-Level Security, SECURITY DEFINER lookups.

Revision ID: 0001
Revises:
"""
from alembic import op

from app.config import settings

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

TENANT_TABLES = ["leads", "qualification_results", "outbox_events", "delivery_attempts", "lead_notes"]
STATUSES = "'INGESTED','SCORED','DISPATCH_PENDING','DISPATCHED','DISPATCH_FAILED','FAILED_PERMANENT'"


def upgrade() -> None:
    pw = settings.APP_DB_PASSWORD.replace("'", "''")
    op.execute(f"""
    DO $$ BEGIN
      IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'imperion_app') THEN
        CREATE ROLE imperion_app LOGIN NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
      END IF;
      ALTER ROLE imperion_app WITH PASSWORD '{pw}' NOSUPERUSER NOBYPASSRLS;
    END $$;""")

    op.execute("""
    CREATE TABLE tenants (
      id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      slug varchar(100) NOT NULL UNIQUE,
      name varchar(255) NOT NULL,
      webhook_secret varchar(255) NOT NULL,
      api_key_hash varchar(64) UNIQUE,
      crm_webhook_url varchar(500),
      created_at timestamptz NOT NULL DEFAULT now()
    )""")

    op.execute(f"""
    CREATE TABLE leads (
      id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
      external_lead_id varchar(255) NOT NULL,
      idempotency_key varchar(255),
      name varchar(255) NOT NULL,
      company varchar(255) NOT NULL DEFAULT '',
      email varchar(255) NOT NULL,
      message text NOT NULL DEFAULT '',
      source jsonb NOT NULL DEFAULT '{{}}'::jsonb,
      raw_payload jsonb NOT NULL,
      status varchar(50) NOT NULL DEFAULT 'INGESTED',
      tier varchar(10),
      score integer,
      correlation_id varchar(100),
      failure_details jsonb,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      CONSTRAINT uq_leads_tenant_external UNIQUE (tenant_id, external_lead_id),
      CONSTRAINT uq_leads_tenant_id_id UNIQUE (tenant_id, id),
      CONSTRAINT ck_leads_status CHECK (status IN ({STATUSES})),
      CONSTRAINT ck_leads_tier CHECK (tier IS NULL OR tier IN ('HOT','WARM','COLD'))
    )""")
    op.execute("CREATE INDEX ix_leads_tenant_created ON leads (tenant_id, created_at DESC, id DESC)")
    op.execute("CREATE INDEX ix_leads_tenant_status_tier ON leads (tenant_id, status, tier)")
    op.execute("CREATE INDEX ix_leads_ingested_stale ON leads (updated_at) WHERE status = 'INGESTED'")

    op.execute("""
    CREATE TABLE lead_notes (
      id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
      lead_id uuid NOT NULL,
      content text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      FOREIGN KEY (tenant_id, lead_id) REFERENCES leads (tenant_id, id) ON DELETE CASCADE
    )""")

    op.execute("""
    CREATE TABLE qualification_results (
      id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
      lead_id uuid NOT NULL UNIQUE,
      score integer NOT NULL CONSTRAINT ck_qr_score CHECK (score BETWEEN 0 AND 100),
      tier varchar(10) NOT NULL CONSTRAINT ck_qr_tier CHECK (tier IN ('HOT','WARM','COLD')),
      intent_category varchar(100) NOT NULL,
      reasoning varchar(250) NOT NULL,
      llm_attempts integer NOT NULL DEFAULT 1,
      provider varchar(20) NOT NULL DEFAULT 'mock',
      created_at timestamptz NOT NULL DEFAULT now(),
      CONSTRAINT ck_qr_reasoning_len CHECK (char_length(reasoning) <= 250),
      FOREIGN KEY (tenant_id, lead_id) REFERENCES leads (tenant_id, id) ON DELETE CASCADE
    )""")

    op.execute("""
    CREATE TABLE outbox_events (
      id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
      lead_id uuid NOT NULL UNIQUE,
      delivery_id uuid NOT NULL UNIQUE,
      payload jsonb NOT NULL,
      status varchar(20) NOT NULL DEFAULT 'PENDING',
      attempts integer NOT NULL DEFAULT 0,
      max_attempts integer NOT NULL,
      next_attempt_at timestamptz NOT NULL DEFAULT now(),
      locked_until timestamptz,
      last_attempt_at timestamptz,
      dispatched_at timestamptz,
      last_error text,
      crm_record_id varchar(255),
      correlation_id varchar(100),
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      CONSTRAINT uq_outbox_tenant_id_id UNIQUE (tenant_id, id),
      CONSTRAINT ck_outbox_status CHECK (status IN ('PENDING','DISPATCHED','FAILED')),
      FOREIGN KEY (tenant_id, lead_id) REFERENCES leads (tenant_id, id) ON DELETE CASCADE
    )""")
    op.execute("CREATE INDEX ix_outbox_pending ON outbox_events (updated_at) WHERE status = 'PENDING'")

    op.execute("""
    CREATE TABLE delivery_attempts (
      id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
      tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
      outbox_id uuid NOT NULL,
      attempt_no integer NOT NULL,
      status_code integer,
      outcome varchar(30) NOT NULL,
      error text,
      duration_ms integer,
      created_at timestamptz NOT NULL DEFAULT now(),
      CONSTRAINT uq_attempt_outbox_no UNIQUE (outbox_id, attempt_no),
      FOREIGN KEY (tenant_id, outbox_id) REFERENCES outbox_events (tenant_id, id) ON DELETE CASCADE
    )""")

    # ---- Row-Level Security -------------------------------------------------
    # NULLIF(...,'') : after a transaction ends the GUC reads back as '' (not NULL);
    # without NULLIF the ''::uuid cast would raise instead of yielding "no rows".
    op.execute("""
    CREATE FUNCTION app_current_tenant() RETURNS uuid LANGUAGE sql STABLE AS
    $$ SELECT NULLIF(current_setting('app.current_tenant_id', true), '')::uuid $$""")
    for t in TENANT_TABLES:
        op.execute(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
        op.execute(
            f"CREATE POLICY tenant_isolation ON {t} "
            f"USING (tenant_id = app_current_tenant()) WITH CHECK (tenant_id = app_current_tenant())"
        )
    op.execute("ALTER TABLE tenants ENABLE ROW LEVEL SECURITY")
    op.execute("CREATE POLICY tenant_self ON tenants FOR SELECT USING (id = app_current_tenant())")

    # ---- Least-privilege grants for the runtime role -------------------------
    op.execute("GRANT USAGE ON SCHEMA public TO imperion_app")
    op.execute("GRANT SELECT ON tenants TO imperion_app")
    op.execute(f"GRANT SELECT, INSERT, UPDATE ON {', '.join(TENANT_TABLES)} TO imperion_app")  # no DELETE/TRUNCATE

    # ---- Narrow cross-tenant doors (SECURITY DEFINER) -------------------------
    # The webhook edge must find a tenant BEFORE it knows the tenant id; the sweeper must
    # look across tenants. Each function returns only what its caller needs.
    op.execute("""
    CREATE FUNCTION auth_tenant_by_slug(p_slug text)
    RETURNS TABLE (id uuid, webhook_secret text) LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path = public, pg_temp AS
    $$ SELECT t.id, t.webhook_secret::text FROM tenants t WHERE t.slug = p_slug $$""")
    op.execute("""
    CREATE FUNCTION auth_tenant_by_api_key(p_hash text)
    RETURNS TABLE (id uuid) LANGUAGE sql STABLE SECURITY DEFINER
    SET search_path = public, pg_temp AS
    $$ SELECT t.id FROM tenants t WHERE t.api_key_hash = p_hash $$""")
    op.execute("""
    CREATE FUNCTION find_stale_work(p_sla_seconds integer, p_limit integer)
    RETURNS TABLE (kind text, tenant_id uuid, entity_id uuid, correlation_id text)
    LANGUAGE sql STABLE SECURITY DEFINER SET search_path = public, pg_temp AS
    $$
      (SELECT 'outbox'::text, o.tenant_id, o.id, o.correlation_id::text FROM outbox_events o
        WHERE o.status = 'PENDING' AND o.next_attempt_at <= now()
          AND (o.locked_until IS NULL OR o.locked_until < now())
          AND o.updated_at < now() - make_interval(secs => p_sla_seconds)
        ORDER BY o.updated_at LIMIT p_limit)
      UNION ALL
      (SELECT 'lead_ingested'::text, l.tenant_id, l.id, l.correlation_id::text FROM leads l
        WHERE l.status = 'INGESTED' AND l.updated_at < now() - make_interval(secs => p_sla_seconds)
        ORDER BY l.updated_at LIMIT p_limit)
    $$""")
    for fn in ("auth_tenant_by_slug(text)", "auth_tenant_by_api_key(text)", "find_stale_work(integer, integer)"):
        op.execute(f"REVOKE ALL ON FUNCTION {fn} FROM PUBLIC")
        op.execute(f"GRANT EXECUTE ON FUNCTION {fn} TO imperion_app")


def downgrade() -> None:
    for fn in ("find_stale_work(integer, integer)", "auth_tenant_by_api_key(text)", "auth_tenant_by_slug(text)"):
        op.execute(f"DROP FUNCTION IF EXISTS {fn}")
    for t in ("delivery_attempts", "outbox_events", "qualification_results", "lead_notes", "leads", "tenants"):
        op.execute(f"DROP TABLE IF EXISTS {t} CASCADE")
    op.execute("DROP FUNCTION IF EXISTS app_current_tenant()")
