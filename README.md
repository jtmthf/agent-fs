# agentfs

An agent-native, object-backed, versioned filesystem.

- **Durability:** file contents and metadata live as immutable,
  content-addressed objects in S3-compatible storage. PostgreSQL holds the
  named heads (filesystems, branches, snapshots, leases).
- **Access:** execution environments mount a filesystem with FUSE (or
  attach it as a block device), or use it through a ConnectRPC API.
  Execution environments hold only an API token, never storage credentials.
- **Versioning:** snapshots, branches and clones are O(1) metadata
  operations. Clients hydrate data lazily. Branch diffs skip identical
  subtrees by hash. GC is safe against concurrent commits.

Inspired by ZFS (copy-on-write trees), Git (content-addressed Merkle
metadata), JuiceFS (metadata/data split over object storage), OverlayBD
(lazy block images) and Ramp's Laminar (agent sandboxes with durable
workspaces).

**Status:** a working prototype. It passes pjdfstest (8,798 tests) on the
FUSE mount and the full end-to-end acceptance scenario (§22 of the spec)
against real PostgreSQL and S3. Measured results:
[docs/benchmarks.md](docs/benchmarks.md). Not production-ready:
[docs/production-readiness.md](docs/production-readiness.md).

## Key results

All measured in one local VM: 4 vCPU, 8 GiB, client, server, PostgreSQL
and S3 together. [Details and caveats](docs/benchmarks.md) ·
[answers to the spec's questions](docs/findings.md).

| | ext4 (local) | agentfs |
|---|---:|---:|
| `go build` / `tsc` / incremental build | 5.68 s / 1.95 s / 1.01 s | 5.13 s / 1.95 s / 0.98 s |
| warm `git status` / `find` over 17.7k files | 5 ms / 31 ms | 8 ms / 152 ms |
| create / delete 10k small files | 0.87 s / 0.05 s | 2.46 s / 0.70 s |
| new machine → `git status` on a 313 MiB workspace | ZFS send/recv via S3: 1.36 s, 374 MiB moved | cold attach: 230 ms, 9.5 MiB fetched |
| snapshot / branch | ZFS: 5 ms / 7 ms | 5 ms / 4 ms (0 bytes per branch) |
| checkpoint per agent turn (20k-file tree) | – | 5.9 ms p50, 21 KiB stored |
| storage for 6 snapshots + 3 branches (acceptance run) | – | 173 MiB logical → 25.5 MiB stored (6.8×) |

- **POSIX:** pjdfstest passes 8,798 of 8,798 in both modes, and 14/14
  targeted semantics tests pass ([support matrix](docs/posix.md)).
- **Integration tests** cover crash recovery, stale-writer fencing, failed
  uploads and GC safety, against real PostgreSQL and S3.

## Quickstart

Requirements: Docker with a Linux VM that has FUSE (colima, Docker Desktop
or native Linux), plus Go 1.27 if you want to build on the host.

```bash
# 1. Dependencies: PostgreSQL + S3 (SeaweedFS), and the agentfs server
cd deploy
docker compose up -d postgres s3
docker compose --profile server up -d --build afs-server   # builds the agentfs:dev image (server, CLI, tools)

# 2. A shell in an execution environment that has only an API token
docker compose run --rm agent bash
```

Inside the agent container (`AFS_SERVER` and `AFS_TOKEN` are preset):

```bash
afs create workspace
mkdir -p /mnt/ws && afs mount workspace /mnt/ws &      # checkpointed mode (default)
cd /mnt/ws && git clone -q https://github.com/junegunn/fzf && cd fzf && go build -o fzf . && cd /

afs ctl checkpoint /mnt/ws --name baseline            # durable snapshot of the mount's state
afs branch create workspace experiment --from baseline
mkdir -p /mnt/exp && afs mount workspace@experiment /mnt/exp &
sed -i 's/^var version = .*/var version = "exp"/' /mnt/exp/fzf/main.go
afs ctl checkpoint /mnt/exp

afs diff workspace@baseline experiment                # → M /fzf/main.go
afs cat workspace@experiment:/fzf/main.go | grep '^var version'
afs promote workspace experiment --expected-head baseline
afs snapshot list workspace --all
afs usage workspace                                   # logical vs physical bytes
kill %1 %2                                            # unmount (publishes a final checkpoint)
```

Without FUSE, from any machine (`go build -o bin/afs ./cmd/afs`, then
`export AFS_SERVER=http://localhost:57070`):

```bash
afs ls -l workspace:/fzf
afs write workspace:/notes.txt ./notes.txt            # committed on return
afs grep workspace:/fzf 'func main'
afs watch workspace                                   # stream change events
afs --json inspect workspace
```

## What's here

| | |
|---|---|
| `cmd/afs` | CLI: filesystems, branches, snapshots, diff, conflicts, promote, restore, clone, file ops, import/export, mount, ctl, cache, gc, usage, benchmark; `--json` everywhere. `afs nbd` and `afs overlay-commit` are the experiments. |
| `cmd/afs-server` | Control plane and gateway (only component with DB/S3 credentials) |
| `cmd/afs-bench` | Agent-workload benchmark driver |
| `pkg/client` | Go SDK (sessions, checkpoints, durable group commit, object API over RPC) |
| `internal/…` | engine, object store, chunking, caches, PostgreSQL metadata, GC, service, FUSE, NBD. See [architecture](docs/architecture.md#code-map) |
| `api/agentfs/v1` | Protobuf/Connect API |
| `migrations/` | PostgreSQL schema |
| `deploy/` | Docker Compose: postgres, s3, afs-server, agent and bench services |
| `tests/integration` | Go integration tests against real PostgreSQL + S3 |
| `tests/posix` | pjdfstest runner and targeted POSIX semantics tests on real mounts |
| `tests/acceptance` | The §22 end-to-end scenario (multiple containers = multiple clients) |
| `demos/` | Execution-environment abstraction (`envctl.sh`) and the §14 demo |
| `benchmarks/` | Benchmark suites, raw results, report generator |
| `experiments/` | Notes on experiments B (overlay) and C (NBD) |
| `docs/` | Architecture, ADRs, benchmarks and analysis, POSIX support, security, production readiness, findings (answers to §24) |

## Tests

```bash
go test -race ./internal/...                       # unit, property and model-based tests
go test -race ./tests/integration/                 # needs `docker compose up -d postgres s3`
docker compose -f deploy/docker-compose.yml run --rm agent bash /src/tests/posix/run-pjdfstest.sh checkpointed
docker compose -f deploy/docker-compose.yml run --rm agent bash /src/tests/posix/run-semantics.sh
AGENTFS_GC_GRACE=90s AGENTFS_MAX_COMMIT_AGE=60s AGENTFS_LEASE_TTL=10s \
  docker compose -f deploy/docker-compose.yml --profile server up -d afs-server && tests/acceptance/acceptance.sh
demos/exec-env-demo.sh
```

## Documentation

- [Architecture](docs/architecture.md)
- [Decision records](docs/adr/)
- [Benchmarks and analysis](docs/benchmarks.md) · [how to reproduce](benchmarks/README.md)
- [Findings: answers to the spike's questions](docs/findings.md)
- [POSIX support matrix](docs/posix.md)
- [Security](docs/security.md)
- [Production readiness](docs/production-readiness.md)
