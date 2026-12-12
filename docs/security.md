# Security and isolation

## Trust boundaries

| component | trusted with | never has |
|---|---|---|
| `afs-server` | PostgreSQL DSN, S3 credentials, HMAC secret for commit tickets | – |
| execution environment (sandbox, FUSE mount, SDK, NBD export) | one agentfs bearer token | database or object-store credentials, object keys of other tenants |
| object store | ciphertext-equivalent opaque frames (compressed or raw) | – |

The compose setup reflects this:

- Only the `afs-server` service has `AGENTFS_DATABASE_URL` and
  `AGENTFS_S3_*` set.
- `agent` containers get `AFS_SERVER` and `AFS_TOKEN` only.

The benchmark container is the one exception: it holds S3 credentials so
that it can upload `zfs send` streams and run the JuiceFS baseline.

## Authentication and authorization

- **Bearer tokens.** Only their SHA-256 hash is stored, in `api_tokens`.
- **Access levels:**
  - `read`: resolve, read, diff, mount immutable.
  - `write`: everything in `read`, plus mount writable, write, branch,
    snapshot, promote and restore.
  - `admin`: everything in `write`, plus create and delete filesystems,
    and GC.
- **Scope.** A token can be scoped to one filesystem (`fs_id`). Scoped
  tokens cannot create or clone filesystems or run tenant-wide operations,
  and they cannot read other filesystems (`TestAuthorizationScopes`).
- **Tenant isolation.** Every metadata query is keyed by tenant. Another
  tenant's filesystem is reported as *not found*, not *forbidden*, so its
  existence doesn't leak.
- **Caching.** Token lookups are cached for 30 s, so revocation takes effect
  within 30 s.

## Object access from sandboxes

Sandboxes read and write objects only through `SessionService`.

**Reads.** `GetObject(hash)` and `GetPackRange(pack, off, len)` are confined
to the caller's tenant prefix (`t/{tenant}/…`).

- Within a tenant, any token that can read *some* filesystem can fetch any
  object whose hash it knows. Hashes are 256-bit and appear only in that
  tenant's metadata, so in practice a sandbox can fetch only what it could
  discover. But this is **not** filesystem-level isolation of objects.
- Making it so would require capability-scoped object URLs: the server
  would issue presigned, prefix-scoped grants per mount. Listed in
  production-readiness.

**Writes.** `PutObjects` and `PutPack` recompute the SHA-256 of every
object, check the claimed size and kind, and decode every frame of a pack.
A forged object is rejected with `DataLoss` (`TestReadOnlyMountAndIntegrity`),
so a compromised sandbox cannot poison deduplication for other filesystems
in its tenant.

**Publishing.** A publish can only move a branch the token may write. It
must reference a root the server can load, and it must carry a valid lease
token and commit ticket.

A malicious writer *can* publish a root that references objects it never
uploaded. The publish then succeeds, but readers get `ENOENT`/`EIO` on those
paths (integrity failure, not data corruption). A production system should
validate reachability at publish time, or at least before promotion. GC
`Verify` exists for this.

## Deduplication and side channels

Deduplication is **per tenant only**:

- the dedup index is keyed by `(tenant, hash)`;
- object keys are prefixed by tenant.

Cross-tenant deduplication would let tenant A learn whether tenant B stores
a given file: upload it, and observe that no PUT happens or that the commit
finishes faster. This was deliberately not built.

Within a tenant the same side channel exists between filesystems.
Filesystems of one tenant are treated as one trust domain.

## Path safety

- `Resolve` normalizes paths against the filesystem root, so `..` cannot go
  above `/` (`TestGatewayFileAPI`, traversal case).
- Symlinks are followed *inside* the filesystem namespace, with a 40-hop
  limit. A symlink to `/../../etc/passwd` resolves within the filesystem
  (`ENOENT`) and never touches the server's own filesystem.
- Names are validated: no `/` or NUL, not `.` or `..`, at most 255 bytes.
- Decoders reject non-canonical encodings and enforce limits:
  - entries per directory;
  - name and target lengths;
  - xattr counts and sizes;
  - inline data size.
- Frames are size-checked before decompression, which prevents
  decompression bombs (`core.MaxObject`).

## FUSE mounts

- Mounts use `default_permissions`: the kernel enforces mode bits and
  ownership. Created inodes get the caller's uid and gid.
- `--allow-other` is off by default.
- The mount needs `/dev/fuse` and `CAP_SYS_ADMIN` in the container. An
  unprivileged alternative is to run `afs mount` outside the sandbox and
  bind-mount the result in, or to use the API only.
- Kernel caches are safe only under the single-writer model (ADR 0002).

## Network

- The server speaks HTTP/2 cleartext (h2c) for local development.
- **Production needs TLS.** Clients already use standard TLS for `https://`
  endpoints.
- `/metrics` and `/debug/stats` are **unauthenticated** and expose counters
  only, no data or paths. They must be bound to an internal interface or put
  behind auth in production.

## Data at rest

- No encryption is done by agentfs; it relies on object-store and
  PostgreSQL encryption at rest.
- Content addressing makes per-object client-side encryption with random
  keys incompatible with deduplication. Convergent encryption would preserve
  deduplication within a tenant but has known confirmation-of-file attacks.
- Out of scope for this prototype.

## Audit

Mutating resource operations (create or delete filesystem, branch,
snapshot, promote, restore, GC) are written to `audit_log` with the actor,
tenant, resource and details.
