package meta

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"agentfs/internal/core"
	"agentfs/internal/obs"
	"agentfs/internal/objects"
)

// Store is the PostgreSQL metadata store.
type Store struct {
	pool *pgxpool.Pool
}

// Open connects and applies migrations from migrationsFS.
func Open(ctx context.Context, dsn string, migrationsFS fs.FS) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if cfg.MaxConns < 32 {
		cfg.MaxConns = 32
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s := &Store{pool: pool}
	if migrationsFS != nil {
		if err := s.migrate(ctx, migrationsFS); err != nil {
			pool.Close()
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func (s *Store) migrate(ctx context.Context, mfs fs.FS) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	// Serialise concurrent migrators.
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(7262)`); err != nil {
		return err
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock(7262)`)
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	names, err := fs.Glob(mfs, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, n := range names {
		var exists bool
		if err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE name=$1)`, n).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		sqlb, err := fs.ReadFile(mfs, n)
		if err != nil {
			return err
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sqlb)); err != nil {
			tx.Rollback(ctx)
			return fmt.Errorf("migration %s: %w", n, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations(name) VALUES ($1)`, n); err != nil {
			tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

// EmbeddedMigrations can be set by the binary embedding migrations/.
var EmbeddedMigrations embed.FS

func isUnique(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "23505"
}

func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func (s *Store) observe(ctx context.Context, op string, start time.Time) {
	obs.MetaLatency.Since(ctx, op, start)
}

func newID() string { return uuid.NewString() }

// --- tenants & tokens --------------------------------------------------------

func (s *Store) EnsureTenant(ctx context.Context, id, name string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO tenants(id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`, id, name)
	return err
}

func (s *Store) GetTenant(ctx context.Context, id string) (Tenant, error) {
	var t Tenant
	err := s.pool.QueryRow(ctx, `SELECT id, name, quota_bytes, max_filesystems FROM tenants WHERE id=$1`, id).
		Scan(&t.ID, &t.Name, &t.QuotaBytes, &t.MaxFilesystems)
	return t, notFound(err)
}

func (s *Store) SetTenantQuota(ctx context.Context, id string, quota *int64, maxFS *int) error {
	_, err := s.pool.Exec(ctx, `UPDATE tenants SET quota_bytes=$2, max_filesystems=$3 WHERE id=$1`, id, quota, maxFS)
	return err
}

func HashToken(tok string) []byte {
	h := sha256.Sum256([]byte(tok))
	return h[:]
}

func (s *Store) CreateToken(ctx context.Context, token string, t Token, expires *time.Time) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO api_tokens(token_hash, tenant_id, name, access, fs_id, expires_at) VALUES ($1,$2,$3,$4,$5,$6)
		ON CONFLICT (token_hash) DO UPDATE SET access=EXCLUDED.access, fs_id=EXCLUDED.fs_id, expires_at=EXCLUDED.expires_at`,
		HashToken(token), t.TenantID, t.Name, t.Access, t.FsID, expires)
	return err
}

func (s *Store) LookupToken(ctx context.Context, token string) (Token, error) {
	defer s.observe(ctx, "lookup_token", time.Now())
	var t Token
	err := s.pool.QueryRow(ctx, `SELECT tenant_id, name, access, fs_id::text FROM api_tokens
		WHERE token_hash=$1 AND (expires_at IS NULL OR expires_at > now())`, HashToken(token)).
		Scan(&t.TenantID, &t.Name, &t.Access, &t.FsID)
	return t, notFound(err)
}

// --- filesystems -------------------------------------------------------------

const fsCols = `id::text, tenant_id, name, state, config, default_branch, cloned_from::text, created_at`

func scanFS(row pgx.Row) (Filesystem, error) {
	var f Filesystem
	var cfg []byte
	err := row.Scan(&f.ID, &f.TenantID, &f.Name, &f.State, &cfg, &f.DefaultBranch, &f.ClonedFrom, &f.CreatedAt)
	if err != nil {
		return f, notFound(err)
	}
	_ = json.Unmarshal(cfg, &f.Config)
	return f, nil
}

// CreateFilesystem inserts a filesystem with its initial snapshot and
// default branch in one transaction.
func (s *Store) CreateFilesystem(ctx context.Context, tenant, name string, cfg FSConfig, root core.Hash, stats core.Stats, clonedFrom *string, author string) (Filesystem, Snapshot, error) {
	defer s.observe(ctx, "create_fs", time.Now())
	obs.MetaTx.Add(ctx, "create_fs", 1)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Filesystem{}, Snapshot{}, err
	}
	defer tx.Rollback(ctx)
	var t Tenant
	if err := tx.QueryRow(ctx, `SELECT id, name, quota_bytes, max_filesystems FROM tenants WHERE id=$1 FOR UPDATE`, tenant).
		Scan(&t.ID, &t.Name, &t.QuotaBytes, &t.MaxFilesystems); err != nil {
		return Filesystem{}, Snapshot{}, notFound(err)
	}
	if t.MaxFilesystems != nil {
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM filesystems WHERE tenant_id=$1 AND state='active'`, tenant).Scan(&n); err != nil {
			return Filesystem{}, Snapshot{}, err
		}
		if n >= *t.MaxFilesystems {
			return Filesystem{}, Snapshot{}, fmt.Errorf("%w: max %d filesystems", ErrQuota, *t.MaxFilesystems)
		}
	}
	cfgb, _ := json.Marshal(cfg)
	id := newID()
	f, err := scanFS(tx.QueryRow(ctx, `INSERT INTO filesystems(id, tenant_id, name, config, cloned_from) VALUES ($1,$2,$3,$4,$5) RETURNING `+fsCols,
		id, tenant, name, cfgb, clonedFrom))
	if err != nil {
		if isUnique(err) {
			return Filesystem{}, Snapshot{}, fmt.Errorf("%w: filesystem %q", ErrExists, name)
		}
		return Filesystem{}, Snapshot{}, err
	}
	kind := "initial"
	if clonedFrom != nil {
		kind = "clone"
	}
	snap, err := insertSnapshot(ctx, tx, Snapshot{FsID: id, Root: root, Kind: kind, Branch: f.DefaultBranch, Author: author,
		LogicalBytes: int64(stats.LogicalBytes), Files: int64(stats.Files)})
	if err != nil {
		return Filesystem{}, Snapshot{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO branches(fs_id, name, head_id, created_from) VALUES ($1,$2,$3,$3)`, id, f.DefaultBranch, snap.ID); err != nil {
		return Filesystem{}, Snapshot{}, err
	}
	audit(ctx, tx, tenant, author, "create_filesystem", &id, map[string]any{"name": name, "cloned_from": clonedFrom})
	return f, snap, tx.Commit(ctx)
}

func audit(ctx context.Context, tx pgx.Tx, tenant, actor, action string, fsID *string, detail map[string]any) {
	b, _ := json.Marshal(detail)
	tx.Exec(ctx, `INSERT INTO audit_log(tenant_id, actor, action, fs_id, detail) VALUES ($1,$2,$3,$4,$5)`, tenant, actor, action, fsID, b)
}

func (s *Store) GetFilesystem(ctx context.Context, tenant, nameOrID string) (Filesystem, error) {
	defer s.observe(ctx, "get_fs", time.Now())
	q := `SELECT ` + fsCols + ` FROM filesystems WHERE tenant_id=$1 AND state='active' AND `
	if _, err := uuid.Parse(nameOrID); err == nil {
		return scanFS(s.pool.QueryRow(ctx, q+`id=$2`, tenant, nameOrID))
	}
	return scanFS(s.pool.QueryRow(ctx, q+`name=$2`, tenant, nameOrID))
}

func (s *Store) ListFilesystems(ctx context.Context, tenant string) ([]Filesystem, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+fsCols+` FROM filesystems WHERE tenant_id=$1 AND state='active' ORDER BY name`, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Filesystem
	for rows.Next() {
		f, err := scanFS(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// DeleteFilesystem removes a filesystem's metadata. Its objects become
// unreachable and are reclaimed by GC (other filesystems sharing the same
// objects, e.g. clones, keep them alive).
func (s *Store) DeleteFilesystem(ctx context.Context, tenant, id, actor string) error {
	obs.MetaTx.Add(ctx, "delete_fs", 1)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var leased int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM branches WHERE fs_id=$1 AND lease_expires > now()`, id).Scan(&leased); err != nil {
		return err
	}
	if leased > 0 {
		return fmt.Errorf("%w: %d branch(es) have active writers", ErrLeaseHeld, leased)
	}
	tag, err := tx.Exec(ctx, `DELETE FROM filesystems WHERE id=$1 AND tenant_id=$2`, id, tenant)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	audit(ctx, tx, tenant, actor, "delete_filesystem", nil, map[string]any{"fs_id": id})
	return tx.Commit(ctx)
}

// --- snapshots ---------------------------------------------------------------

const snapCols = `id::text, fs_id::text, name, root, parent_id::text, kind, coalesce(branch,''), author, message, metadata, logical_bytes, files, created_at`

func scanSnap(row pgx.Row) (Snapshot, error) {
	var sn Snapshot
	var root, md []byte
	err := row.Scan(&sn.ID, &sn.FsID, &sn.Name, &root, &sn.ParentID, &sn.Kind, &sn.Branch, &sn.Author, &sn.Message, &md,
		&sn.LogicalBytes, &sn.Files, &sn.CreatedAt)
	if err != nil {
		return sn, notFound(err)
	}
	sn.Root, _ = core.HashFromBytes(root)
	_ = json.Unmarshal(md, &sn.Metadata)
	return sn, nil
}

func insertSnapshot(ctx context.Context, tx pgx.Tx, sn Snapshot) (Snapshot, error) {
	md, _ := json.Marshal(sn.Metadata)
	if sn.Metadata == nil {
		md = []byte("{}")
	}
	out, err := scanSnap(tx.QueryRow(ctx, `INSERT INTO snapshots(id, fs_id, name, root, parent_id, kind, branch, author, message, metadata, logical_bytes, files)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING `+snapCols,
		newID(), sn.FsID, sn.Name, sn.Root.Bytes(), sn.ParentID, sn.Kind, sn.Branch, sn.Author, sn.Message, md, sn.LogicalBytes, sn.Files))
	if err != nil && isUnique(err) {
		return out, fmt.Errorf("%w: snapshot name", ErrExists)
	}
	return out, err
}

// GetSnapshot finds a snapshot by id or name.
func (s *Store) GetSnapshot(ctx context.Context, fsID, nameOrID string) (Snapshot, error) {
	defer s.observe(ctx, "get_snapshot", time.Now())
	if _, err := uuid.Parse(nameOrID); err == nil {
		return scanSnap(s.pool.QueryRow(ctx, `SELECT `+snapCols+` FROM snapshots WHERE fs_id=$1 AND id=$2`, fsID, nameOrID))
	}
	return scanSnap(s.pool.QueryRow(ctx, `SELECT `+snapCols+` FROM snapshots WHERE fs_id=$1 AND name=$2`, fsID, nameOrID))
}

// ListSnapshots lists snapshots, newest first. If all is false only named
// snapshots are returned.
func (s *Store) ListSnapshots(ctx context.Context, fsID string, all bool, limit int) ([]Snapshot, error) {
	if limit <= 0 {
		limit = 1000
	}
	q := `SELECT ` + snapCols + ` FROM snapshots WHERE fs_id=$1`
	if !all {
		q += ` AND name IS NOT NULL`
	}
	q += ` ORDER BY created_at DESC, id LIMIT $2`
	rows, err := s.pool.Query(ctx, q, fsID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Snapshot
	for rows.Next() {
		sn, err := scanSnap(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sn)
	}
	return out, rows.Err()
}

// NameSnapshot creates a named snapshot pointing at an existing root
// (snapshotting a branch head is a metadata-only operation).
func (s *Store) NameSnapshot(ctx context.Context, fsID string, from Snapshot, name, author, message string, md map[string]string) (Snapshot, error) {
	obs.MetaTx.Add(ctx, "create_snapshot", 1)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	defer tx.Rollback(ctx)
	parent := from.ID
	sn, err := insertSnapshot(ctx, tx, Snapshot{FsID: fsID, Name: &name, Root: from.Root, ParentID: &parent, Kind: "manual",
		Branch: from.Branch, Author: author, Message: message, Metadata: md, LogicalBytes: from.LogicalBytes, Files: from.Files})
	if err != nil {
		return Snapshot{}, err
	}
	return sn, tx.Commit(ctx)
}

// DeleteSnapshot removes a snapshot. Snapshots that are branch heads
// cannot be deleted.
func (s *Store) DeleteSnapshot(ctx context.Context, fsID, id string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM branches WHERE fs_id=$1 AND (head_id=$2)`, fsID, id).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		return fmt.Errorf("%w: snapshot is the head of %d branch(es)", ErrConflict, n)
	}
	if _, err := tx.Exec(ctx, `UPDATE branches SET created_from=NULL WHERE fs_id=$1 AND created_from=$2`, fsID, id); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `DELETE FROM snapshots WHERE fs_id=$1 AND id=$2`, fsID, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return tx.Commit(ctx)
}

// PruneCheckpoints applies checkpoint retention: unnamed checkpoint (and
// promote/restore record) snapshots are kept only for the newest keep per
// existing branch; those of deleted branches are dropped. Branch heads and
// branch origins are never pruned. Returns the number deleted.
func (s *Store) PruneCheckpoints(ctx context.Context, fsID string, keep int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM snapshots s
		WHERE s.fs_id=$1 AND s.name IS NULL AND s.kind IN ('checkpoint', 'promote', 'restore')
		  AND NOT EXISTS (SELECT 1 FROM branches b WHERE b.head_id=s.id OR b.created_from=s.id)
		  AND (NOT EXISTS (SELECT 1 FROM branches b WHERE b.fs_id=s.fs_id AND b.name=s.branch)
		       OR s.id NOT IN (SELECT id FROM (
		            SELECT id, row_number() OVER (PARTITION BY branch ORDER BY created_at DESC) AS rn
		            FROM snapshots WHERE fs_id=$1 AND name IS NULL AND kind IN ('checkpoint', 'promote', 'restore')) x
		          WHERE rn <= $2))`, fsID, keep)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// --- branches ----------------------------------------------------------------

const branchCols = `b.fs_id::text, b.name, b.head_id::text, s.root, b.generation, b.fence, b.lease_holder, b.lease_token, b.lease_expires, b.lease_mode, b.created_from::text, b.created_at, b.updated_at`

func scanBranch(row pgx.Row) (Branch, error) {
	var b Branch
	var root []byte
	err := row.Scan(&b.FsID, &b.Name, &b.HeadID, &root, &b.Generation, &b.Fence, &b.LeaseHolder, &b.LeaseToken, &b.LeaseExpires,
		&b.LeaseMode, &b.CreatedFrom, &b.CreatedAt, &b.UpdatedAt)
	if err != nil {
		return b, notFound(err)
	}
	b.HeadRoot, _ = core.HashFromBytes(root)
	return b, nil
}

func (s *Store) GetBranch(ctx context.Context, fsID, name string) (Branch, error) {
	defer s.observe(ctx, "get_branch", time.Now())
	return scanBranch(s.pool.QueryRow(ctx, `SELECT `+branchCols+` FROM branches b JOIN snapshots s ON s.id=b.head_id WHERE b.fs_id=$1 AND b.name=$2`, fsID, name))
}

func (s *Store) ListBranches(ctx context.Context, fsID string) ([]Branch, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+branchCols+` FROM branches b JOIN snapshots s ON s.id=b.head_id WHERE b.fs_id=$1 ORDER BY b.name`, fsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Branch
	for rows.Next() {
		b, err := scanBranch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// CreateBranch creates a branch whose head is an existing snapshot. This
// is a metadata-only O(1) operation regardless of filesystem size.
func (s *Store) CreateBranch(ctx context.Context, fsID, name, fromSnapshot string) (Branch, error) {
	start := time.Now()
	defer s.observe(ctx, "create_branch", start)
	obs.MetaTx.Add(ctx, "create_branch", 1)
	_, err := s.pool.Exec(ctx, `INSERT INTO branches(fs_id, name, head_id, created_from) VALUES ($1,$2,$3,$3)`, fsID, name, fromSnapshot)
	if err != nil {
		if isUnique(err) {
			return Branch{}, fmt.Errorf("%w: branch %q", ErrExists, name)
		}
		return Branch{}, err
	}
	obs.VersionLat.Since(ctx, "branch_create", start)
	return s.GetBranch(ctx, fsID, name)
}

func (s *Store) DeleteBranch(ctx context.Context, fsID, name string, force bool) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var def string
	if err := tx.QueryRow(ctx, `SELECT default_branch FROM filesystems WHERE id=$1`, fsID).Scan(&def); err != nil {
		return notFound(err)
	}
	if def == name {
		return fmt.Errorf("%w: cannot delete the default branch", ErrConflict)
	}
	var leased bool
	err = tx.QueryRow(ctx, `SELECT coalesce(lease_expires > now(), false) FROM branches WHERE fs_id=$1 AND name=$2 FOR UPDATE`, fsID, name).Scan(&leased)
	if err != nil {
		return notFound(err)
	}
	if leased && !force {
		return ErrLeaseHeld
	}
	if _, err := tx.Exec(ctx, `DELETE FROM branches WHERE fs_id=$1 AND name=$2`, fsID, name); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Publish atomically advances a branch head (compare-and-swap) after
// validating the writer's fencing token. This is the commit point of the
// commit protocol: every object reachable from req.Root must already be
// durable.
func (s *Store) Publish(ctx context.Context, req PublishRequest) (PublishResult, error) {
	start := time.Now()
	defer s.observe(ctx, "publish", start)
	obs.MetaTx.Add(ctx, "publish", 1)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return PublishResult{}, err
	}
	defer tx.Rollback(ctx)
	var (
		headID      string
		gen         int64
		holder      *string
		token       *int64
		expires     *time.Time
		dbNow       time.Time
	)
	err = tx.QueryRow(ctx, `SELECT head_id::text, generation, lease_holder, lease_token, lease_expires, now() FROM branches
		WHERE fs_id=$1 AND name=$2 FOR UPDATE`, req.FsID, req.Branch).Scan(&headID, &gen, &holder, &token, &expires, &dbNow)
	if err != nil {
		return PublishResult{}, notFound(err)
	}
	if err := checkWriter(req.Token, req.Holder, holder, token, expires, dbNow); err != nil {
		return PublishResult{}, err
	}
	if req.ExpectedHead != nil && *req.ExpectedHead != headID {
		return PublishResult{}, fmt.Errorf("%w: expected head %s, current %s", ErrConflict, short(*req.ExpectedHead), short(headID))
	}
	if req.ExpectedGeneration != nil && *req.ExpectedGeneration != gen {
		return PublishResult{}, fmt.Errorf("%w: expected generation %d, current %d", ErrConflict, *req.ExpectedGeneration, gen)
	}
	if req.MaxAge > 0 && !req.StartedAt.IsZero() && time.Since(req.StartedAt) > req.MaxAge {
		return PublishResult{}, ErrCommitSlow
	}
	kind := req.Kind
	if kind == "" {
		kind = "checkpoint"
	}
	sn, err := insertSnapshot(ctx, tx, Snapshot{FsID: req.FsID, Name: req.Name, Root: req.Root, ParentID: &headID, Kind: kind,
		Branch: req.Branch, Author: req.Author, Message: req.Message, Metadata: req.Metadata,
		LogicalBytes: int64(req.Stats.LogicalBytes), Files: int64(req.Stats.Files)})
	if err != nil {
		return PublishResult{}, err
	}
	if err := tx.QueryRow(ctx, `UPDATE branches SET head_id=$3, generation=generation+1, updated_at=now() WHERE fs_id=$1 AND name=$2 RETURNING generation`,
		req.FsID, req.Branch, sn.ID).Scan(&gen); err != nil {
		return PublishResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return PublishResult{}, err
	}
	return PublishResult{Snapshot: sn, Generation: gen}, nil
}

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

// checkWriter enforces lease fencing for head updates.
func checkWriter(reqToken int64, reqHolder string, holder *string, token *int64, expires *time.Time, now time.Time) error {
	active := holder != nil && expires != nil && expires.After(now)
	if reqToken != 0 {
		// A fenced writer must hold the current token. If a newer lease
		// was issued (token advanced) the writer is stale, even if the new
		// lease has since expired.
		if token == nil || *token != reqToken {
			return ErrStaleWriter
		}
		return nil
	}
	if active {
		return fmt.Errorf("%w (holder %s)", ErrLeaseHeld, *holder)
	}
	return nil
}

// SetHead points a branch at an existing snapshot: used by promote and
// restore. If expectedRoot is set the update is a compare-and-swap on the
// branch's current root (the state, not the snapshot row identity).
func (s *Store) SetHead(ctx context.Context, fsID, branch, snapshotID string, expectedRoot *core.Hash, kind, author, message string) (Branch, Snapshot, error) {
	obs.MetaTx.Add(ctx, "set_head", 1)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Branch{}, Snapshot{}, err
	}
	defer tx.Rollback(ctx)
	var headID string
	var headRoot []byte
	var holder *string
	var token *int64
	var expires *time.Time
	var dbNow time.Time
	err = tx.QueryRow(ctx, `SELECT b.head_id::text, s.root, b.lease_holder, b.lease_token, b.lease_expires, now()
		FROM branches b JOIN snapshots s ON s.id=b.head_id WHERE b.fs_id=$1 AND b.name=$2 FOR UPDATE OF b`,
		fsID, branch).Scan(&headID, &headRoot, &holder, &token, &expires, &dbNow)
	if err != nil {
		return Branch{}, Snapshot{}, notFound(err)
	}
	if err := checkWriter(0, "", holder, token, expires, dbNow); err != nil {
		return Branch{}, Snapshot{}, err
	}
	if expectedRoot != nil {
		cur, _ := core.HashFromBytes(headRoot)
		if cur != *expectedRoot {
			return Branch{}, Snapshot{}, fmt.Errorf("%w: expected root %s, current %s", ErrConflict, expectedRoot.Short(), cur.Short())
		}
	}
	target, err := scanSnap(tx.QueryRow(ctx, `SELECT `+snapCols+` FROM snapshots WHERE fs_id=$1 AND id=$2`, fsID, snapshotID))
	if err != nil {
		return Branch{}, Snapshot{}, err
	}
	// Record the head change as its own snapshot so lineage shows it.
	sn, err := insertSnapshot(ctx, tx, Snapshot{FsID: fsID, Root: target.Root, ParentID: &headID, Kind: kind, Branch: branch,
		Author: author, Message: message, Metadata: map[string]string{"source_snapshot": target.ID},
		LogicalBytes: target.LogicalBytes, Files: target.Files})
	if err != nil {
		return Branch{}, Snapshot{}, err
	}
	if _, err := tx.Exec(ctx, `UPDATE branches SET head_id=$3, generation=generation+1, updated_at=now() WHERE fs_id=$1 AND name=$2`, fsID, branch, sn.ID); err != nil {
		return Branch{}, Snapshot{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Branch{}, Snapshot{}, err
	}
	b, err := s.GetBranch(ctx, fsID, branch)
	return b, sn, err
}

// --- leases ------------------------------------------------------------------

// AcquireLease grants an exclusive writer lease, issuing a new fencing
// token. It fails if another holder's lease is active. Re-acquiring by the
// same holder renews the lease but still issues a new token.
func (s *Store) AcquireLease(ctx context.Context, fsID, branch, holder, mode string, ttl time.Duration) (Lease, error) {
	defer s.observe(ctx, "acquire_lease", time.Now())
	obs.MetaTx.Add(ctx, "lease", 1)
	var l Lease
	err := s.pool.QueryRow(ctx, `
		UPDATE branches SET fence = fence + 1, lease_token = fence + 1, lease_holder = $3,
		       lease_expires = now() + $4 * interval '1 millisecond', lease_mode = $5
		WHERE fs_id=$1 AND name=$2 AND (lease_holder IS NULL OR lease_expires <= now() OR lease_holder = $3)
		RETURNING fs_id::text, name, lease_holder, lease_token, lease_expires, lease_mode`,
		fsID, branch, holder, ttl.Milliseconds(), mode).Scan(&l.FsID, &l.Branch, &l.Holder, &l.Token, &l.Expires, &l.Mode)
	if errors.Is(err, pgx.ErrNoRows) {
		if _, gerr := s.GetBranch(ctx, fsID, branch); gerr != nil {
			return l, gerr
		}
		return l, ErrLeaseHeld
	}
	return l, err
}

// RenewLease extends a lease if the token is still current.
func (s *Store) RenewLease(ctx context.Context, fsID, branch string, token int64, ttl time.Duration) (Lease, error) {
	var l Lease
	err := s.pool.QueryRow(ctx, `
		UPDATE branches SET lease_expires = now() + $4 * interval '1 millisecond'
		WHERE fs_id=$1 AND name=$2 AND lease_token=$3
		RETURNING fs_id::text, name, lease_holder, lease_token, lease_expires, lease_mode`,
		fsID, branch, token, ttl.Milliseconds()).Scan(&l.FsID, &l.Branch, &l.Holder, &l.Token, &l.Expires, &l.Mode)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, ErrStaleWriter
	}
	return l, err
}

// ReleaseLease ends a lease if the token is still current. The fence
// counter is retained so old tokens stay invalid.
func (s *Store) ReleaseLease(ctx context.Context, fsID, branch string, token int64) error {
	_, err := s.pool.Exec(ctx, `UPDATE branches SET lease_holder=NULL, lease_expires=NULL, lease_mode=NULL
		WHERE fs_id=$1 AND name=$2 AND lease_token=$3`, fsID, branch, token)
	return err
}

// BreakLease forcibly revokes a lease (admin): the next acquire issues a
// higher token, fencing the old holder out.
func (s *Store) BreakLease(ctx context.Context, fsID, branch string) error {
	_, err := s.pool.Exec(ctx, `UPDATE branches SET lease_holder=NULL, lease_expires=NULL, lease_mode=NULL, lease_token=NULL, fence=fence+1
		WHERE fs_id=$1 AND name=$2`, fsID, branch)
	return err
}

// --- clients & mounts --------------------------------------------------------

func (s *Store) RegisterClient(ctx context.Context, tenant, id, name, kind string) (Client, error) {
	if id == "" {
		id = newID()
	}
	var c Client
	err := s.pool.QueryRow(ctx, `INSERT INTO clients(id, tenant_id, name, kind) VALUES ($1,$2,$3,$4)
		ON CONFLICT (id) DO UPDATE SET last_seen=now(), name=EXCLUDED.name
		RETURNING id::text, tenant_id, name, kind, last_seen`, id, tenant, name, kind).Scan(&c.ID, &c.TenantID, &c.Name, &c.Kind, &c.LastSeen)
	return c, err
}

func (s *Store) CreateMount(ctx context.Context, m Mount) (Mount, error) {
	m.ID = newID()
	err := s.pool.QueryRow(ctx, `INSERT INTO mounts(id, client_id, fs_id, branch, snapshot_id, root, mode, read_only)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING created_at, heartbeat_at`,
		m.ID, m.ClientID, m.FsID, m.Branch, m.SnapshotID, m.Root.Bytes(), m.Mode, m.ReadOnly).Scan(&m.CreatedAt, &m.Heartbeat)
	if err == nil {
		obs.ActiveLeases.Add(ctx, "mounts", 1)
	}
	return m, err
}

// HeartbeatMount refreshes a mount and updates its pinned root.
func (s *Store) HeartbeatMount(ctx context.Context, id string, root core.Hash) error {
	tag, err := s.pool.Exec(ctx, `UPDATE mounts SET heartbeat_at=now(), root=$2 WHERE id=$1`, id, root.Bytes())
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

func (s *Store) DeleteMount(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM mounts WHERE id=$1`, id)
	if err == nil && tag.RowsAffected() > 0 {
		obs.ActiveLeases.Add(ctx, "mounts", -1)
	}
	return err
}

func (s *Store) ListMounts(ctx context.Context, fsID string) ([]Mount, error) {
	rows, err := s.pool.Query(ctx, `SELECT id::text, client_id::text, fs_id::text, branch, snapshot_id::text, root, mode, read_only, created_at, heartbeat_at
		FROM mounts WHERE fs_id=$1 ORDER BY created_at`, fsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Mount
	for rows.Next() {
		var m Mount
		var root []byte
		if err := rows.Scan(&m.ID, &m.ClientID, &m.FsID, &m.Branch, &m.SnapshotID, &root, &m.Mode, &m.ReadOnly, &m.CreatedAt, &m.Heartbeat); err != nil {
			return nil, err
		}
		m.Root, _ = core.HashFromBytes(root)
		out = append(out, m)
	}
	return out, rows.Err()
}

// ExpireMounts deletes mounts whose heartbeat is older than ttl.
func (s *Store) ExpireMounts(ctx context.Context, ttl time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM mounts WHERE heartbeat_at < now() - $1 * interval '1 millisecond'`, ttl.Milliseconds())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// --- blob index (objects.Index) ---------------------------------------------

// BlobIndex adapts Store to objects.Index.
type BlobIndex struct{ S *Store }

func (b BlobIndex) Lookup(ctx context.Context, tenant string, hs []core.Hash) (map[core.Hash]objects.Location, error) {
	defer b.S.observe(ctx, "blob_lookup", time.Now())
	obs.MetaTx.Add(ctx, "blob_lookup", 1)
	keys := make([][]byte, len(hs))
	for i := range hs {
		keys[i] = hs[i].Bytes()
	}
	// Touch-on-lookup: refreshing touched_at under the row lock is what
	// makes dedup safe against a concurrent GC sweep.
	rows, err := b.S.pool.Query(ctx, `UPDATE blobs SET touched_at=now() WHERE tenant_id=$1 AND hash = ANY($2::bytea[])
		RETURNING hash, kind, size, stored, pack, off`, tenant, keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[core.Hash]objects.Location{}
	for rows.Next() {
		var h, pack []byte
		var kind int16
		var size, stored int32
		var off int64
		if err := rows.Scan(&h, &kind, &size, &stored, &pack, &off); err != nil {
			return nil, err
		}
		hh, _ := core.HashFromBytes(h)
		ph, _ := core.HashFromBytes(pack)
		out[hh] = objects.Location{Kind: objects.Kind(kind), Ref: core.Ref{Hash: hh, Size: uint32(size), Stored: uint32(stored), Pack: ph, Off: uint64(off)}}
	}
	return out, rows.Err()
}

func (b BlobIndex) Register(ctx context.Context, tenant string, locs []objects.Location) error {
	if len(locs) == 0 {
		return nil
	}
	defer b.S.observe(ctx, "blob_register", time.Now())
	obs.MetaTx.Add(ctx, "blob_register", 1)
	n := len(locs)
	hashes := make([][]byte, n)
	kinds := make([]int16, n)
	sizes := make([]int32, n)
	stored := make([]int32, n)
	packs := make([][]byte, n)
	offs := make([]int64, n)
	for i, l := range locs {
		hashes[i] = l.Ref.Hash.Bytes()
		kinds[i] = int16(l.Kind)
		sizes[i] = int32(l.Ref.Size)
		stored[i] = int32(l.Ref.Stored)
		if l.Ref.Packed() {
			packs[i] = l.Ref.Pack.Bytes()
		}
		offs[i] = int64(l.Ref.Off)
	}
	_, err := b.S.pool.Exec(ctx, `INSERT INTO blobs(tenant_id, hash, kind, size, stored, pack, off)
		SELECT $1, * FROM unnest($2::bytea[], $3::int2[], $4::int4[], $5::int4[], $6::bytea[], $7::int8[])
		ON CONFLICT (tenant_id, hash) DO UPDATE SET touched_at = now()`,
		tenant, hashes, kinds, sizes, stored, packs, offs)
	return err
}

// --- GC support ------------------------------------------------------------

// LiveRoots returns every root that must be retained for a tenant: all
// snapshots (named and retained checkpoints, which include branch heads),
// active mounts and unexpired pins.
func (s *Store) LiveRoots(ctx context.Context, tenant string, mountTTL time.Duration) ([]core.Hash, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT s.root FROM snapshots s JOIN filesystems f ON f.id=s.fs_id WHERE f.tenant_id=$1
		UNION SELECT m.root FROM mounts m JOIN filesystems f ON f.id=m.fs_id WHERE f.tenant_id=$1
		      AND m.heartbeat_at > now() - $2 * interval '1 millisecond'
		UNION SELECT p.root FROM pins p WHERE p.tenant_id=$1 AND (p.expires_at IS NULL OR p.expires_at > now())`, tenant, mountTTL.Milliseconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []core.Hash
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		h, _ := core.HashFromBytes(b)
		out = append(out, h)
	}
	return out, rows.Err()
}

func (s *Store) AddPin(ctx context.Context, tenant string, root core.Hash, reason string, ttl time.Duration) (int64, error) {
	var exp *time.Time
	if ttl > 0 {
		t := time.Now().Add(ttl)
		exp = &t
	}
	var id int64
	err := s.pool.QueryRow(ctx, `INSERT INTO pins(tenant_id, root, reason, expires_at) VALUES ($1,$2,$3,$4) RETURNING id`, tenant, root.Bytes(), reason, exp).Scan(&id)
	return id, err
}

func (s *Store) RemovePin(ctx context.Context, id int64) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM pins WHERE id=$1`, id)
	return err
}

// SweepCandidate is an indexed object that may be deleted.
type SweepCandidate struct {
	Hash   core.Hash
	Pack   core.Hash
	Stored int64
}

// IndexedObjects streams every blob row of a tenant (for orphan detection).
func (s *Store) IndexedObjects(ctx context.Context, tenant string, fn func(h, pack core.Hash, kind int16, stored int64, touched time.Time) error) error {
	rows, err := s.pool.Query(ctx, `SELECT hash, pack, kind, stored, touched_at FROM blobs WHERE tenant_id=$1`, tenant)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var h, p []byte
		var kind int16
		var stored int64
		var t time.Time
		if err := rows.Scan(&h, &p, &kind, &stored, &t); err != nil {
			return err
		}
		hh, _ := core.HashFromBytes(h)
		ph, _ := core.HashFromBytes(p)
		if err := fn(hh, ph, kind, stored, t); err != nil {
			return err
		}
	}
	return rows.Err()
}

// ClaimStandalone atomically removes the index row of a standalone object
// if it has not been touched since cutoff. Only after a successful claim
// may the object be deleted from storage.
func (s *Store) ClaimStandalone(ctx context.Context, tenant string, h core.Hash, cutoff time.Time) (bool, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM blobs WHERE tenant_id=$1 AND hash=$2 AND pack IS NULL AND touched_at < $3`, tenant, h.Bytes(), cutoff)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// ClaimPack atomically removes every index row pointing into a pack if
// none was touched since cutoff (rows are locked so a concurrent Lookup
// either completes first, protecting the pack, or finds nothing).
func (s *Store) ClaimPack(ctx context.Context, tenant string, pack core.Hash, cutoff time.Time) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var recent bool
	if err := tx.QueryRow(ctx, `SELECT coalesce(bool_or(touched_at >= $3), false) FROM
		(SELECT touched_at FROM blobs WHERE tenant_id=$1 AND pack=$2 FOR UPDATE) t`, tenant, pack.Bytes(), cutoff).Scan(&recent); err != nil {
		return false, err
	}
	if recent {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `DELETE FROM blobs WHERE tenant_id=$1 AND pack=$2`, tenant, pack.Bytes()); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

// DeleteIndexRows removes rows for hashes (used for rows pointing at
// objects confirmed missing).
func (s *Store) DeleteIndexRows(ctx context.Context, tenant string, hs []core.Hash) error {
	keys := make([][]byte, len(hs))
	for i := range hs {
		keys[i] = hs[i].Bytes()
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM blobs WHERE tenant_id=$1 AND hash = ANY($2::bytea[])`, tenant, keys)
	return err
}

func (s *Store) StartGCRun(ctx context.Context, tenant string, dry bool) (GCRun, error) {
	var r GCRun
	err := s.pool.QueryRow(ctx, `INSERT INTO gc_runs(tenant_id, dry_run) VALUES ($1,$2) RETURNING id, tenant_id, dry_run, started_at`, tenant, dry).
		Scan(&r.ID, &r.TenantID, &r.DryRun, &r.StartedAt)
	return r, err
}

func (s *Store) FinishGCRun(ctx context.Context, r GCRun) error {
	_, err := s.pool.Exec(ctx, `UPDATE gc_runs SET finished_at=now(), roots=$2, live_objects=$3, live_packs=$4, swept_objects=$5,
		swept_bytes=$6, quarantined=$7, error=$8 WHERE id=$1`, r.ID, r.Roots, r.LiveObjects, r.LivePacks, r.SweptObjects, r.SweptBytes, r.Quarantined, r.Error)
	return err
}

func (s *Store) ListGCRuns(ctx context.Context, tenant string, limit int) ([]GCRun, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, tenant_id, dry_run, started_at, finished_at, roots, live_objects, live_packs, swept_objects, swept_bytes, quarantined, error
		FROM gc_runs WHERE tenant_id=$1 ORDER BY id DESC LIMIT $2`, tenant, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []GCRun
	for rows.Next() {
		var r GCRun
		if err := rows.Scan(&r.ID, &r.TenantID, &r.DryRun, &r.StartedAt, &r.FinishedAt, &r.Roots, &r.LiveObjects, &r.LivePacks,
			&r.SweptObjects, &r.SweptBytes, &r.Quarantined, &r.Error); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// TenantUsage reports logical bytes summed over branch heads and the
// physical bytes indexed for the tenant.
type Usage struct {
	LogicalHeadBytes int64 `json:"logical_head_bytes"`
	LogicalAllBytes  int64 `json:"logical_all_snapshot_bytes"`
	IndexedObjects   int64 `json:"indexed_objects"`
	IndexedBytes     int64 `json:"indexed_stored_bytes"`
	Snapshots        int64 `json:"snapshots"`
	Branches         int64 `json:"branches"`
}

func (s *Store) TenantUsage(ctx context.Context, tenant string) (Usage, error) {
	var u Usage
	err := s.pool.QueryRow(ctx, `SELECT
		coalesce((SELECT sum(s.logical_bytes) FROM branches b JOIN snapshots s ON s.id=b.head_id JOIN filesystems f ON f.id=b.fs_id WHERE f.tenant_id=$1),0)::bigint,
		coalesce((SELECT sum(s.logical_bytes) FROM snapshots s JOIN filesystems f ON f.id=s.fs_id WHERE f.tenant_id=$1),0)::bigint,
		(SELECT count(*) FROM blobs WHERE tenant_id=$1),
		coalesce((SELECT sum(stored) FROM blobs WHERE tenant_id=$1),0)::bigint,
		(SELECT count(*) FROM snapshots s JOIN filesystems f ON f.id=s.fs_id WHERE f.tenant_id=$1),
		(SELECT count(*) FROM branches b JOIN filesystems f ON f.id=b.fs_id WHERE f.tenant_id=$1)`, tenant).
		Scan(&u.LogicalHeadBytes, &u.LogicalAllBytes, &u.IndexedObjects, &u.IndexedBytes, &u.Snapshots, &u.Branches)
	return u, err
}

// Ping checks connectivity.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// ValidName checks resource names (filesystems, branches, snapshots).
func ValidName(n string) error {
	if n == "" || len(n) > 128 {
		return fmt.Errorf("invalid name %q", n)
	}
	for _, c := range n {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("-_.", c)) {
			return fmt.Errorf("invalid name %q: use [A-Za-z0-9._-]", n)
		}
	}
	return nil
}
