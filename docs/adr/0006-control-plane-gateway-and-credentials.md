# ADR 0006: Execution environments hold only an agentfs token

Status: accepted

## Decision
- The `afs-server` is the only component holding PostgreSQL and object
  store credentials.
- Clients (FUSE mounts, SDK sessions, NBD exports) talk to it over
  ConnectRPC with a bearer token. Tokens are scoped by access level
  (read / write / admin) and optionally to one filesystem.
- Object reads and writes go through the server's session API
  (`GetObject`, `GetPackRange`, `PutObjects`, `PutPack`). The server
  verifies that every uploaded object hashes to its claimed address and that
  every pack frame decodes. A compromised sandbox cannot corrupt other
  objects or reach other tenants' key prefixes.
- The file API (read/write/grep/glob/watch) runs server-side through a
  per-branch gateway volume. Agents without FUSE (or without a privileged
  container) get full functionality.

## Consequences
- All object traffic flows through the server, which becomes a throughput
  hop. In production this would use presigned, prefix-scoped URLs or a
  horizontally scaled stateless object proxy tier. See production-readiness.
- Revoking a token immediately cuts off a sandbox's access. The server
  caches token lookups for 30 s, so revocation can lag by up to 30 s.
