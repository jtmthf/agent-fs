-- agentfs metadata schema.
--
-- PostgreSQL holds mutable resource metadata and committed filesystem
-- heads. File contents and filesystem trees live in immutable objects; a
-- snapshot row only records the address of a root object.

CREATE TABLE tenants (
    id              text PRIMARY KEY,
    name            text NOT NULL,
    quota_bytes     bigint,            -- logical bytes across filesystems; NULL = unlimited
    max_filesystems integer,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_tokens (
    token_hash  bytea PRIMARY KEY,     -- sha256 of the bearer token
    tenant_id   text NOT NULL REFERENCES tenants(id),
    name        text NOT NULL,
    -- access: read | write | admin. fs_id NULL = all filesystems of the tenant.
    access      text NOT NULL CHECK (access IN ('read', 'write', 'admin')),
    fs_id       uuid,
    created_at  timestamptz NOT NULL DEFAULT now(),
    expires_at  timestamptz
);

CREATE TABLE filesystems (
    id             uuid PRIMARY KEY,
    tenant_id      text NOT NULL REFERENCES tenants(id),
    name           text NOT NULL,
    state          text NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'deleted')),
    config         jsonb NOT NULL DEFAULT '{}',
    default_branch text NOT NULL DEFAULT 'main',
    cloned_from    uuid,
    created_at     timestamptz NOT NULL DEFAULT now(),
    deleted_at     timestamptz
);
CREATE UNIQUE INDEX filesystems_tenant_name ON filesystems (tenant_id, name) WHERE state = 'active';

-- Every committed version is a snapshot row. Named snapshots are retained
-- until deleted; unnamed checkpoints are subject to the retention policy.
CREATE TABLE snapshots (
    id            uuid PRIMARY KEY,
    fs_id         uuid NOT NULL REFERENCES filesystems(id) ON DELETE CASCADE,
    name          text,
    root          bytea NOT NULL,
    parent_id     uuid REFERENCES snapshots(id) ON DELETE SET NULL,
    kind          text NOT NULL CHECK (kind IN ('initial', 'manual', 'checkpoint', 'restore', 'promote', 'import', 'clone')),
    branch        text,
    author        text NOT NULL DEFAULT '',
    message       text NOT NULL DEFAULT '',
    metadata      jsonb NOT NULL DEFAULT '{}',
    logical_bytes bigint NOT NULL DEFAULT 0,
    files         bigint NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX snapshots_fs_name ON snapshots (fs_id, name) WHERE name IS NOT NULL;
CREATE INDEX snapshots_fs_created ON snapshots (fs_id, created_at DESC);
CREATE INDEX snapshots_root ON snapshots (root);

CREATE TABLE branches (
    fs_id         uuid NOT NULL REFERENCES filesystems(id) ON DELETE CASCADE,
    name          text NOT NULL,
    head_id       uuid NOT NULL REFERENCES snapshots(id),
    generation    bigint NOT NULL DEFAULT 1,   -- bumped on every head change
    -- Writer lease with fencing. fence is the highest token ever issued for
    -- this branch; a commit carrying a token lower than lease_token is from
    -- a stale writer and is rejected.
    fence         bigint NOT NULL DEFAULT 0,
    lease_holder  text,
    lease_token   bigint,
    lease_expires timestamptz,
    lease_mode    text,
    created_from  uuid REFERENCES snapshots(id) ON DELETE SET NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (fs_id, name)
);

CREATE TABLE clients (
    id         uuid PRIMARY KEY,
    tenant_id  text NOT NULL REFERENCES tenants(id),
    name       text NOT NULL,
    kind       text NOT NULL DEFAULT 'generic',
    created_at timestamptz NOT NULL DEFAULT now(),
    last_seen  timestamptz NOT NULL DEFAULT now()
);

-- A mount pins the root it reads from so GC keeps it alive while active.
CREATE TABLE mounts (
    id           uuid PRIMARY KEY,
    client_id    uuid NOT NULL REFERENCES clients(id) ON DELETE CASCADE,
    fs_id        uuid NOT NULL REFERENCES filesystems(id) ON DELETE CASCADE,
    branch       text,
    snapshot_id  uuid,
    root         bytea NOT NULL,
    mode         text NOT NULL,
    read_only    boolean NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    heartbeat_at timestamptz NOT NULL DEFAULT now()
);

-- Blob index: deduplication and GC protection. touched_at is refreshed
-- whenever a writer reuses an object; GC only deletes objects whose rows
-- were not touched within the grace period, inside the same transaction
-- that removes the rows, so a concurrent dedup hit either sees the row (and
-- protects it) or does not (and uploads a fresh copy).
CREATE TABLE blobs (
    tenant_id  text NOT NULL,
    hash       bytea NOT NULL,
    kind       smallint NOT NULL,
    size       integer NOT NULL,
    stored     integer NOT NULL,
    pack       bytea,
    off        bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    touched_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, hash)
);
CREATE INDEX blobs_pack ON blobs (tenant_id, pack) WHERE pack IS NOT NULL;

CREATE TABLE pins (
    id         bigserial PRIMARY KEY,
    tenant_id  text NOT NULL,
    root       bytea NOT NULL,
    reason     text NOT NULL,
    expires_at timestamptz
);

CREATE TABLE gc_runs (
    id            bigserial PRIMARY KEY,
    tenant_id     text NOT NULL,
    dry_run       boolean NOT NULL,
    started_at    timestamptz NOT NULL DEFAULT now(),
    finished_at   timestamptz,
    roots         bigint NOT NULL DEFAULT 0,
    live_objects  bigint NOT NULL DEFAULT 0,
    live_packs    bigint NOT NULL DEFAULT 0,
    swept_objects bigint NOT NULL DEFAULT 0,
    swept_bytes   bigint NOT NULL DEFAULT 0,
    quarantined   bigint NOT NULL DEFAULT 0,
    error         text
);

CREATE TABLE audit_log (
    id         bigserial PRIMARY KEY,
    tenant_id  text NOT NULL,
    actor      text NOT NULL,
    action     text NOT NULL,
    fs_id      uuid,
    detail     jsonb NOT NULL DEFAULT '{}',
    at         timestamptz NOT NULL DEFAULT now()
);
