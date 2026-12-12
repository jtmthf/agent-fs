// Package service is agentfs's server-side business logic: resource
// management, authorization, the commit protocol entry points used by
// remote clients, and the file gateway that serves programmatic file
// operations without any execution environment.
package service

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"agentfs/internal/cache"
	"agentfs/internal/chunker"
	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/internal/gc"
	"agentfs/internal/meta"
	"agentfs/internal/objects"
	"agentfs/internal/obs"
	"agentfs/internal/storage"
)

type Config struct {
	CacheDir        string
	CacheBytes      int64
	SpoolDir        string
	GCGrace         time.Duration
	MaxCommitAge    time.Duration
	LeaseTTL        time.Duration
	MountTTL        time.Duration
	GatewayIdle     time.Duration
	Engine          engine.Config
	Secret          []byte
	ServerID        string
	KeepCheckpoints int
}

func DefaultConfig() Config {
	return Config{
		CacheDir:        filepath.Join(os.TempDir(), "agentfs-server-cache"),
		CacheBytes:      4 << 30,
		GCGrace:         time.Hour,
		MaxCommitAge:    20 * time.Minute,
		LeaseTTL:        30 * time.Second,
		MountTTL:        2 * time.Minute,
		GatewayIdle:     30 * time.Second,
		Engine:          engine.DefaultConfig(),
		KeepCheckpoints: 100,
	}
}

// Principal is an authenticated caller.
type Principal struct {
	Tenant string
	Actor  string
	Access string
	FsID   *string // restrict to one filesystem
}

// Can checks access to a filesystem (fsID "" = tenant-level operation).
func (p Principal) Can(fsID, need string) error {
	if meta.AccessRank(p.Access) < meta.AccessRank(need) {
		return fmt.Errorf("%w: %s access required", meta.ErrForbidden, need)
	}
	if p.FsID != nil && (fsID == "" || *p.FsID != fsID) {
		return fmt.Errorf("%w: token is scoped to another filesystem", meta.ErrForbidden)
	}
	return nil
}

type Service struct {
	cfg   Config
	Meta  *meta.Store
	Store storage.Store

	mu   sync.Mutex
	envs map[string]*engine.Env     // tenant|configkey
	rds  map[string]*objects.Reader // tenant
	gws  map[string]*gateway        // fsID/branch
	ros  map[core.Hash]*roVolume    // read-only volumes by root
	hub  hub
	stop chan struct{}
}

type roVolume struct {
	v    *engine.Volume
	used time.Time
}

func New(cfg Config, m *meta.Store, st storage.Store) (*Service, error) {
	if len(cfg.Secret) == 0 {
		cfg.Secret = make([]byte, 32)
		rand.Read(cfg.Secret)
	}
	if cfg.ServerID == "" {
		h, _ := os.Hostname()
		cfg.ServerID = fmt.Sprintf("%s-%d", h, os.Getpid())
	}
	if cfg.MaxCommitAge >= cfg.GCGrace {
		return nil, errors.New("MaxCommitAge must be smaller than GCGrace")
	}
	s := &Service{cfg: cfg, Meta: m, Store: st, envs: map[string]*engine.Env{}, rds: map[string]*objects.Reader{},
		gws: map[string]*gateway{}, ros: map[core.Hash]*roVolume{}, stop: make(chan struct{})}
	go s.maintenance()
	return s, nil
}

func (s *Service) Config() Config { return s.cfg }

func (s *Service) Close() {
	close(s.stop)
	s.mu.Lock()
	gws := make([]*gateway, 0, len(s.gws))
	for _, g := range s.gws {
		gws = append(gws, g)
	}
	s.mu.Unlock()
	for _, g := range gws {
		s.closeGateway(context.Background(), g)
	}
}

// ObjectsAPI returns a tenant-scoped object API. verify must be true for
// untrusted (remote) callers.
func (s *Service) ObjectsAPI(tenant string, verify bool) objects.API {
	return &objects.Direct{Store: s.Store, Index: meta.BlobIndex{S: s.Meta}, Tenant: tenant, Verify: verify}
}

func (s *Service) reader(tenant string) (*objects.Reader, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.rds[tenant]; ok {
		return r, nil
	}
	// Per-tenant cache directories: a content address known to one tenant
	// must never be served from another tenant's data.
	disk, err := cache.OpenDisk(filepath.Join(s.cfg.CacheDir, "t-"+tenant), s.cfg.CacheBytes)
	if err != nil {
		return nil, err
	}
	r := objects.NewReader(s.ObjectsAPI(tenant, false), disk, objects.DefaultReaderConfig())
	s.rds[tenant] = r
	return r, nil
}

// EngineConfig derives an engine configuration from filesystem config.
func (s *Service) EngineConfig(fc meta.FSConfig) (engine.Config, error) {
	ec := s.cfg.Engine
	if fc.Chunker != "" {
		c, err := chunker.Parse(fc.Chunker)
		if err != nil {
			return ec, err
		}
		ec.Chunker = c
	}
	if fc.InlineMax > 0 {
		ec.InlineMax = min(fc.InlineMax, core.MaxInline)
	} else if fc.InlineMax < 0 {
		ec.InlineMax = 0 // inlining disabled
	}
	if fc.PackThreshold != 0 {
		ec.Writer.PackThreshold = max(fc.PackThreshold, 0)
	}
	if fc.Compress != nil {
		ec.Writer.Compress = *fc.Compress
	}
	return ec, nil
}

// Env returns the engine environment for a tenant and filesystem config.
func (s *Service) Env(tenant string, fc meta.FSConfig) (*engine.Env, error) {
	ec, err := s.EngineConfig(fc)
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("%s|%s|%d|%d|%v", tenant, ec.Chunker.Name(), ec.InlineMax, ec.Writer.PackThreshold, ec.Writer.Compress)
	s.mu.Lock()
	e, ok := s.envs[key]
	s.mu.Unlock()
	if ok {
		return e, nil
	}
	rd, err := s.reader(tenant)
	if err != nil {
		return nil, err
	}
	spool := s.cfg.SpoolDir
	if spool == "" {
		spool = filepath.Join(s.cfg.CacheDir, "spool")
	}
	e, err = engine.NewEnv(rd, ec, spool)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if old, ok := s.envs[key]; ok {
		e = old
	} else {
		s.envs[key] = e
	}
	s.mu.Unlock()
	return e, nil
}

// --- filesystems ---------------------------------------------------------------

func (s *Service) fs(ctx context.Context, p Principal, nameOrID, need string) (meta.Filesystem, error) {
	f, err := s.Meta.GetFilesystem(ctx, p.Tenant, nameOrID)
	if err != nil {
		return f, fmt.Errorf("filesystem %q: %w", nameOrID, err)
	}
	return f, p.Can(f.ID, need)
}

func (s *Service) CreateFilesystem(ctx context.Context, p Principal, name string, fc meta.FSConfig) (meta.Filesystem, meta.Snapshot, error) {
	if err := p.Can("", meta.AccessWrite); err != nil {
		return meta.Filesystem{}, meta.Snapshot{}, err
	}
	if p.FsID != nil {
		return meta.Filesystem{}, meta.Snapshot{}, fmt.Errorf("%w: scoped tokens cannot create filesystems", meta.ErrForbidden)
	}
	if err := meta.ValidName(name); err != nil {
		return meta.Filesystem{}, meta.Snapshot{}, err
	}
	env, err := s.Env(p.Tenant, fc)
	if err != nil {
		return meta.Filesystem{}, meta.Snapshot{}, err
	}
	root, r, err := env.EmptyRoot(ctx, 0, 0)
	if err != nil {
		return meta.Filesystem{}, meta.Snapshot{}, err
	}
	return s.Meta.CreateFilesystem(ctx, p.Tenant, name, fc, root, r.Stats, nil, p.Actor)
}

func (s *Service) ListFilesystems(ctx context.Context, p Principal) ([]meta.Filesystem, error) {
	fss, err := s.Meta.ListFilesystems(ctx, p.Tenant)
	if err != nil {
		return nil, err
	}
	out := fss[:0]
	for _, f := range fss {
		if p.Can(f.ID, meta.AccessRead) == nil {
			out = append(out, f)
		}
	}
	return out, nil
}

// FSInfo is a filesystem with its branches and storage statistics.
type FSInfo struct {
	Filesystem meta.Filesystem `json:"filesystem"`
	Branches   []meta.Branch   `json:"branches"`
	Snapshots  int             `json:"named_snapshots"`
	Mounts     []meta.Mount    `json:"mounts"`
	Head       core.Stats      `json:"head_stats"`
}

func (s *Service) GetFilesystem(ctx context.Context, p Principal, name string) (FSInfo, error) {
	f, err := s.fs(ctx, p, name, meta.AccessRead)
	if err != nil {
		return FSInfo{}, err
	}
	info := FSInfo{Filesystem: f}
	if info.Branches, err = s.Meta.ListBranches(ctx, f.ID); err != nil {
		return info, err
	}
	snaps, err := s.Meta.ListSnapshots(ctx, f.ID, false, 10000)
	if err != nil {
		return info, err
	}
	info.Snapshots = len(snaps)
	if info.Mounts, err = s.Meta.ListMounts(ctx, f.ID); err != nil {
		return info, err
	}
	for _, b := range info.Branches {
		if b.Name == f.DefaultBranch {
			env, err := s.Env(p.Tenant, f.Config)
			if err != nil {
				return info, err
			}
			r, err := env.LoadRoot(ctx, b.HeadRoot)
			if err != nil {
				return info, err
			}
			info.Head = r.Stats
		}
	}
	return info, nil
}

func (s *Service) DeleteFilesystem(ctx context.Context, p Principal, name string) error {
	f, err := s.fs(ctx, p, name, meta.AccessAdmin)
	if err != nil {
		return err
	}
	s.closeGatewaysFor(ctx, f.ID)
	return s.Meta.DeleteFilesystem(ctx, p.Tenant, f.ID, p.Actor)
}

// CloneFilesystem creates a new filesystem whose initial state is a branch
// head or snapshot of another. No file contents or metadata objects are
// copied: the clone shares every object with its source.
func (s *Service) CloneFilesystem(ctx context.Context, p Principal, src, ref, newName string) (meta.Filesystem, meta.Snapshot, error) {
	f, err := s.fs(ctx, p, src, meta.AccessRead)
	if err != nil {
		return meta.Filesystem{}, meta.Snapshot{}, err
	}
	if err := p.Can("", meta.AccessWrite); err != nil || p.FsID != nil {
		return meta.Filesystem{}, meta.Snapshot{}, fmt.Errorf("%w: cloning requires tenant-wide write access", meta.ErrForbidden)
	}
	if err := meta.ValidName(newName); err != nil {
		return meta.Filesystem{}, meta.Snapshot{}, err
	}
	rr, err := s.ResolveRef(ctx, f, ref)
	if err != nil {
		return meta.Filesystem{}, meta.Snapshot{}, err
	}
	env, err := s.Env(p.Tenant, f.Config)
	if err != nil {
		return meta.Filesystem{}, meta.Snapshot{}, err
	}
	r, err := env.LoadRoot(ctx, rr.Root)
	if err != nil {
		return meta.Filesystem{}, meta.Snapshot{}, err
	}
	src2 := f.ID
	return s.Meta.CreateFilesystem(ctx, p.Tenant, newName, f.Config, rr.Root, r.Stats, &src2, p.Actor)
}

// --- refs ------------------------------------------------------------------------

// ResolvedRef identifies a committed version.
type ResolvedRef struct {
	Root       core.Hash      `json:"root"`
	SnapshotID string         `json:"snapshot_id"`
	Branch     *meta.Branch   `json:"branch,omitempty"`
	Snapshot   *meta.Snapshot `json:"snapshot,omitempty"`
}

// ResolveRef resolves "" (default branch), a branch name, a snapshot name
// or id, "branch:<name>" or "snap:<name>".
func (s *Service) ResolveRef(ctx context.Context, f meta.Filesystem, ref string) (ResolvedRef, error) {
	kind := ""
	if k, v, ok := strings.Cut(ref, ":"); ok && (k == "branch" || k == "snap" || k == "snapshot") {
		kind, ref = k, v
	}
	if ref == "" {
		ref, kind = f.DefaultBranch, "branch"
	}
	if kind == "" || kind == "branch" {
		b, err := s.Meta.GetBranch(ctx, f.ID, ref)
		if err == nil {
			return ResolvedRef{Root: b.HeadRoot, SnapshotID: b.HeadID, Branch: &b}, nil
		}
		if kind == "branch" || !errors.Is(err, meta.ErrNotFound) {
			return ResolvedRef{}, fmt.Errorf("branch %q: %w", ref, err)
		}
	}
	sn, err := s.Meta.GetSnapshot(ctx, f.ID, ref)
	if err != nil {
		return ResolvedRef{}, fmt.Errorf("ref %q: %w", ref, err)
	}
	return ResolvedRef{Root: sn.Root, SnapshotID: sn.ID, Snapshot: &sn}, nil
}

// --- branches & snapshots ------------------------------------------------------------

func (s *Service) CreateBranch(ctx context.Context, p Principal, fsName, name, from string) (meta.Branch, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessWrite)
	if err != nil {
		return meta.Branch{}, err
	}
	if err := meta.ValidName(name); err != nil {
		return meta.Branch{}, err
	}
	rr, err := s.ResolveRef(ctx, f, from)
	if err != nil {
		return meta.Branch{}, err
	}
	return s.Meta.CreateBranch(ctx, f.ID, name, rr.SnapshotID)
}

func (s *Service) ListBranches(ctx context.Context, p Principal, fsName string) ([]meta.Branch, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessRead)
	if err != nil {
		return nil, err
	}
	return s.Meta.ListBranches(ctx, f.ID)
}

func (s *Service) DeleteBranch(ctx context.Context, p Principal, fsName, name string, force bool) error {
	f, err := s.fs(ctx, p, fsName, meta.AccessWrite)
	if err != nil {
		return err
	}
	s.closeGateway(ctx, s.getGateway(f.ID, name))
	if force {
		if err := p.Can(f.ID, meta.AccessAdmin); err != nil {
			return err
		}
	}
	return s.Meta.DeleteBranch(ctx, f.ID, name, force)
}

// CreateSnapshot names the current committed state of a branch. If the
// gateway holds uncommitted state for the branch it is committed first.
// (Uncommitted changes held by a remote client's mount are not visible to
// the server; clients snapshot through their session instead.)
func (s *Service) CreateSnapshot(ctx context.Context, p Principal, fsName, branch, name, message string, md map[string]string) (meta.Snapshot, error) {
	start := time.Now()
	f, err := s.fs(ctx, p, fsName, meta.AccessWrite)
	if err != nil {
		return meta.Snapshot{}, err
	}
	if err := meta.ValidName(name); err != nil {
		return meta.Snapshot{}, err
	}
	if branch == "" {
		branch = f.DefaultBranch
	}
	if g := s.getGateway(f.ID, branch); g != nil {
		if _, err := s.commitGateway(ctx, g, p.Actor, "pre-snapshot checkpoint"); err != nil {
			return meta.Snapshot{}, err
		}
	}
	rr, err := s.ResolveRef(ctx, f, "branch:"+branch)
	if err != nil {
		return meta.Snapshot{}, err
	}
	head, err := s.Meta.GetSnapshot(ctx, f.ID, rr.SnapshotID)
	if err != nil {
		return meta.Snapshot{}, err
	}
	sn, err := s.Meta.NameSnapshot(ctx, f.ID, head, name, p.Actor, message, md)
	if err == nil {
		obs.VersionLat.Since(ctx, "snapshot_create", start)
	}
	return sn, err
}

func (s *Service) ListSnapshots(ctx context.Context, p Principal, fsName string, all bool, limit int) ([]meta.Snapshot, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessRead)
	if err != nil {
		return nil, err
	}
	return s.Meta.ListSnapshots(ctx, f.ID, all, limit)
}

func (s *Service) DeleteSnapshot(ctx context.Context, p Principal, fsName, ref string) error {
	f, err := s.fs(ctx, p, fsName, meta.AccessWrite)
	if err != nil {
		return err
	}
	sn, err := s.Meta.GetSnapshot(ctx, f.ID, strings.TrimPrefix(ref, "snap:"))
	if err != nil {
		return err
	}
	return s.Meta.DeleteSnapshot(ctx, f.ID, sn.ID)
}

// Restore points branch at a snapshot (compare-and-swap if expectedHead).
func (s *Service) Restore(ctx context.Context, p Principal, fsName, branch, ref string, expectedHead *string) (meta.Branch, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessWrite)
	if err != nil {
		return meta.Branch{}, err
	}
	if branch == "" {
		branch = f.DefaultBranch
	}
	rr, err := s.ResolveRef(ctx, f, ref)
	if err != nil {
		return meta.Branch{}, err
	}
	exp, err := s.resolveExpected(ctx, f, expectedHead)
	if err != nil {
		return meta.Branch{}, err
	}
	s.closeGateway(ctx, s.getGateway(f.ID, branch))
	b, _, err := s.Meta.SetHead(ctx, f.ID, branch, rr.SnapshotID, exp, "restore", p.Actor, "restore "+ref)
	return b, err
}

// Promote makes target's head equal to source's head (compare-and-swap).
func (s *Service) Promote(ctx context.Context, p Principal, fsName, source, target string, expectedHead *string) (meta.Branch, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessWrite)
	if err != nil {
		return meta.Branch{}, err
	}
	if target == "" {
		target = f.DefaultBranch
	}
	src, err := s.ResolveRef(ctx, f, source)
	if err != nil {
		return meta.Branch{}, err
	}
	exp, err := s.resolveExpected(ctx, f, expectedHead)
	if err != nil {
		return meta.Branch{}, err
	}
	s.closeGateway(ctx, s.getGateway(f.ID, target))
	b, _, err := s.Meta.SetHead(ctx, f.ID, target, src.SnapshotID, exp, "promote", p.Actor, "promote "+source)
	return b, err
}

// resolveExpected turns an expected-head reference (snapshot name or id,
// "branch:<name>", or a 64-hex root address) into the expected root.
func (s *Service) resolveExpected(ctx context.Context, f meta.Filesystem, exp *string) (*core.Hash, error) {
	if exp == nil || *exp == "" {
		return nil, nil
	}
	if h, err := core.ParseHash(*exp); err == nil {
		return &h, nil
	}
	rr, err := s.ResolveRef(ctx, f, *exp)
	if err != nil {
		return nil, fmt.Errorf("expected head %q: %w", *exp, err)
	}
	return &rr.Root, nil
}

// Diff compares two refs.
func (s *Service) Diff(ctx context.Context, p Principal, fsA, refA, fsB, refB string, opts engine.DiffOptions) ([]engine.Change, engine.DiffStats, error) {
	start := time.Now()
	fa, err := s.fs(ctx, p, fsA, meta.AccessRead)
	if err != nil {
		return nil, engine.DiffStats{}, err
	}
	fb := fa
	if fsB != "" && fsB != fsA {
		if fb, err = s.fs(ctx, p, fsB, meta.AccessRead); err != nil {
			return nil, engine.DiffStats{}, err
		}
	}
	ra, err := s.ResolveRef(ctx, fa, refA)
	if err != nil {
		return nil, engine.DiffStats{}, err
	}
	rb, err := s.ResolveRef(ctx, fb, refB)
	if err != nil {
		return nil, engine.DiffStats{}, err
	}
	env, err := s.Env(p.Tenant, fa.Config)
	if err != nil {
		return nil, engine.DiffStats{}, err
	}
	ch, st, err := env.Diff(ctx, ra.Root, rb.Root, opts)
	obs.VersionLat.Since(ctx, "diff", start)
	return ch, st, err
}

func (s *Service) Conflicts(ctx context.Context, p Principal, fsName, base, ours, theirs string) ([]engine.Conflict, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessRead)
	if err != nil {
		return nil, err
	}
	var roots [3]core.Hash
	for i, r := range []string{base, ours, theirs} {
		rr, err := s.ResolveRef(ctx, f, r)
		if err != nil {
			return nil, err
		}
		roots[i] = rr.Root
	}
	env, err := s.Env(p.Tenant, f.Config)
	if err != nil {
		return nil, err
	}
	return env.Conflicts(ctx, roots[0], roots[1], roots[2])
}

// --- commit protocol for remote clients ----------------------------------------------

func (s *Service) AcquireLease(ctx context.Context, p Principal, fsName, branch, holder, mode string) (meta.Lease, meta.Branch, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessWrite)
	if err != nil {
		return meta.Lease{}, meta.Branch{}, err
	}
	if branch == "" {
		branch = f.DefaultBranch
	}
	if g := s.getGateway(f.ID, branch); g != nil {
		// Hand the branch over from the gateway to the client.
		s.closeGateway(ctx, g)
	}
	l, err := s.Meta.AcquireLease(ctx, f.ID, branch, holder, mode, s.cfg.LeaseTTL)
	if err != nil {
		return l, meta.Branch{}, err
	}
	obs.ActiveLeases.Add(ctx, "leases", 1)
	b, err := s.Meta.GetBranch(ctx, f.ID, branch)
	return l, b, err
}

func (s *Service) RenewLease(ctx context.Context, p Principal, fsID, branch string, token int64) (meta.Lease, error) {
	if err := p.Can(fsID, meta.AccessWrite); err != nil {
		return meta.Lease{}, err
	}
	return s.Meta.RenewLease(ctx, fsID, branch, token, s.cfg.LeaseTTL)
}

func (s *Service) ReleaseLease(ctx context.Context, p Principal, fsID, branch string, token int64) error {
	if err := p.Can(fsID, meta.AccessWrite); err != nil {
		return err
	}
	obs.ActiveLeases.Add(ctx, "leases", -1)
	return s.Meta.ReleaseLease(ctx, fsID, branch, token)
}

// CommitTicket returns a server-signed timestamp that a client presents at
// publish; publishes whose ticket is older than MaxCommitAge are rejected
// (this bounds how long uploaded-but-unpublished objects can be relied on,
// which GC's grace window depends on). The server's clock is the only
// clock involved.
func (s *Service) CommitTicket(fsID, branch string) string {
	ts := strconv.FormatInt(time.Now().UnixNano(), 10)
	return ts + "." + s.sign(fsID+"|"+branch+"|"+ts)
}

func (s *Service) sign(msg string) string {
	m := hmac.New(sha256.New, s.cfg.Secret)
	m.Write([]byte(msg))
	return hex.EncodeToString(m.Sum(nil))
}

func (s *Service) checkTicket(fsID, branch, ticket string) (time.Time, error) {
	ts, sig, ok := strings.Cut(ticket, ".")
	if !ok || !hmac.Equal([]byte(sig), []byte(s.sign(fsID+"|"+branch+"|"+ts))) {
		return time.Time{}, fmt.Errorf("%w: invalid commit ticket", meta.ErrForbidden)
	}
	n, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(0, n), nil
}

// PublishArgs is a remote client's commit.
type PublishArgs struct {
	FsID, Branch string
	Token        int64
	Holder       string
	ExpectedHead string
	Ticket       string
	Root         core.Hash
	Name         *string
	Kind         string
	Message      string
	Metadata     map[string]string
}

// Publish validates and publishes a client commit. The root object (and
// everything it references) must already have been uploaded.
func (s *Service) Publish(ctx context.Context, p Principal, a PublishArgs) (meta.PublishResult, error) {
	if err := p.Can(a.FsID, meta.AccessWrite); err != nil {
		return meta.PublishResult{}, err
	}
	started, err := s.checkTicket(a.FsID, a.Branch, a.Ticket)
	if err != nil {
		return meta.PublishResult{}, err
	}
	f, err := s.Meta.GetFilesystem(ctx, p.Tenant, a.FsID)
	if err != nil {
		return meta.PublishResult{}, err
	}
	env, err := s.Env(p.Tenant, f.Config)
	if err != nil {
		return meta.PublishResult{}, err
	}
	// The root must exist and decode; stats come from the root itself.
	r, err := env.LoadRoot(ctx, a.Root)
	if err != nil {
		return meta.PublishResult{}, fmt.Errorf("publish: root not durable: %w", err)
	}
	if err := s.checkQuota(ctx, p.Tenant, f.ID, a.Branch, r.Stats); err != nil {
		return meta.PublishResult{}, err
	}
	var exp *string
	if a.ExpectedHead != "" {
		exp = &a.ExpectedHead
	}
	return s.Meta.Publish(ctx, meta.PublishRequest{
		FsID: a.FsID, Branch: a.Branch, ExpectedHead: exp, Token: a.Token, Holder: a.Holder,
		Root: a.Root, Stats: r.Stats, Kind: a.Kind, Name: a.Name, Author: p.Actor, Message: a.Message, Metadata: a.Metadata,
		StartedAt: started, MaxAge: s.cfg.MaxCommitAge,
	})
}

func (s *Service) checkQuota(ctx context.Context, tenant, fsID, branch string, st core.Stats) error {
	t, err := s.Meta.GetTenant(ctx, tenant)
	if err != nil || t.QuotaBytes == nil {
		return err
	}
	u, err := s.Meta.TenantUsage(ctx, tenant)
	if err != nil {
		return err
	}
	cur := int64(0)
	if b, err := s.Meta.GetBranch(ctx, fsID, branch); err == nil {
		if sn, err := s.Meta.GetSnapshot(ctx, fsID, b.HeadID); err == nil {
			cur = sn.LogicalBytes
		}
	}
	if u.LogicalHeadBytes-cur+int64(st.LogicalBytes) > *t.QuotaBytes {
		return fmt.Errorf("%w: tenant logical quota %d bytes", meta.ErrQuota, *t.QuotaBytes)
	}
	return nil
}

// --- mounts -------------------------------------------------------------------------------

func (s *Service) RegisterMount(ctx context.Context, p Principal, m meta.Mount, clientName, clientKind string) (meta.Mount, error) {
	start := time.Now()
	if err := p.Can(m.FsID, meta.AccessRead); err != nil {
		return meta.Mount{}, err
	}
	if !m.ReadOnly {
		if err := p.Can(m.FsID, meta.AccessWrite); err != nil {
			return meta.Mount{}, err
		}
	}
	c, err := s.Meta.RegisterClient(ctx, p.Tenant, m.ClientID, clientName, clientKind)
	if err != nil {
		return meta.Mount{}, err
	}
	m.ClientID = c.ID
	out, err := s.Meta.CreateMount(ctx, m)
	obs.VersionLat.Since(ctx, "mount_register", start)
	return out, err
}

// --- GC & usage -----------------------------------------------------------------------------

func (s *Service) GC(ctx context.Context, p Principal, o gc.Options) (*gc.Report, error) {
	if err := p.Can("", meta.AccessAdmin); err != nil {
		return nil, err
	}
	if p.FsID != nil {
		return nil, fmt.Errorf("%w: GC requires a tenant-wide admin token", meta.ErrForbidden)
	}
	env, err := s.Env(p.Tenant, meta.FSConfig{})
	if err != nil {
		return nil, err
	}
	if o.Grace == 0 {
		o.Grace = s.cfg.GCGrace
	}
	if o.Grace <= s.cfg.MaxCommitAge {
		return nil, fmt.Errorf("gc grace %s must exceed max commit age %s", o.Grace, s.cfg.MaxCommitAge)
	}
	if o.MountTTL == 0 {
		o.MountTTL = s.cfg.MountTTL
	}
	if o.KeepCheckpoints == 0 {
		o.KeepCheckpoints = s.cfg.KeepCheckpoints
	}
	c := &gc.Collector{Meta: s.Meta, Store: s.Store, Env: env, Tenant: p.Tenant}
	return c.Run(ctx, o)
}

// Usage reports logical vs physical storage for the tenant.
type Usage struct {
	meta.Usage
	PhysicalBytes   int64   `json:"physical_bytes"`
	PhysicalObjects int64   `json:"physical_objects"`
	SharingRatio    float64 `json:"sharing_ratio"` // logical (all heads) / physical
}

// FSUsage is the storage accounting of one filesystem.
type FSUsage struct {
	Filesystem         string      `json:"filesystem"`
	Branches           int         `json:"branches"`
	Snapshots          int         `json:"snapshots"`
	LogicalDefaultHead int64       `json:"logical_default_head_bytes"`
	LogicalAllHeads    int64       `json:"logical_all_heads_bytes"`
	LogicalAllSnaps    int64       `json:"logical_all_snapshots_bytes"`
	Physical           gc.RefStats `json:"physical"`
	// Logical bytes of every head and snapshot divided by the unique stored
	// bytes they reference: the space saved by copy-on-write sharing,
	// deduplication and compression together.
	SharingRatio float64 `json:"sharing_ratio"`
	DedupRatio   float64 `json:"dedup_ratio"` // all-snapshot logical / unique logical (no compression)
}

// FilesystemUsage computes logical vs physical usage for one filesystem by
// walking every snapshot and head (cost grows with the unique metadata).
func (s *Service) FilesystemUsage(ctx context.Context, p Principal, fsName string) (FSUsage, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessRead)
	if err != nil {
		return FSUsage{}, err
	}
	brs, err := s.Meta.ListBranches(ctx, f.ID)
	if err != nil {
		return FSUsage{}, err
	}
	snaps, err := s.Meta.ListSnapshots(ctx, f.ID, true, 1<<30)
	if err != nil {
		return FSUsage{}, err
	}
	u := FSUsage{Filesystem: f.Name, Branches: len(brs), Snapshots: len(snaps)}
	var roots []core.Hash
	byID := map[string]meta.Snapshot{}
	for _, sn := range snaps {
		byID[sn.ID] = sn
		u.LogicalAllSnaps += sn.LogicalBytes
		roots = append(roots, sn.Root)
	}
	for _, b := range brs {
		sn := byID[b.HeadID]
		u.LogicalAllHeads += sn.LogicalBytes
		if b.Name == f.DefaultBranch {
			u.LogicalDefaultHead = sn.LogicalBytes
		}
		roots = append(roots, b.HeadRoot)
	}
	env, err := s.Env(p.Tenant, f.Config)
	if err != nil {
		return u, err
	}
	if u.Physical, err = gc.Referenced(ctx, env, roots); err != nil {
		return u, err
	}
	if u.Physical.StoredBytes > 0 {
		u.SharingRatio = float64(u.LogicalAllSnaps) / float64(u.Physical.StoredBytes)
	}
	if u.Physical.LogicalBytes > 0 {
		u.DedupRatio = float64(u.LogicalAllSnaps) / float64(u.Physical.LogicalBytes)
	}
	return u, nil
}

func (s *Service) Usage(ctx context.Context, p Principal) (Usage, error) {
	if err := p.Can("", meta.AccessRead); err != nil {
		return Usage{}, err
	}
	u, err := s.Meta.TenantUsage(ctx, p.Tenant)
	if err != nil {
		return Usage{}, err
	}
	out := Usage{Usage: u}
	err = s.Store.List(ctx, objects.TenantPrefix(p.Tenant), func(oi storage.ObjectInfo) error {
		if !strings.Contains(oi.Key, "/q/") {
			out.PhysicalBytes += oi.Size
			out.PhysicalObjects++
		}
		return nil
	})
	if out.PhysicalBytes > 0 {
		out.SharingRatio = float64(u.LogicalHeadBytes) / float64(out.PhysicalBytes)
	}
	return out, err
}

// maintenance renews gateway leases, closes idle gateways, expires stale
// mounts and drops cached read-only volumes.
func (s *Service) maintenance() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		s.mu.Lock()
		var gws []*gateway
		for _, g := range s.gws {
			gws = append(gws, g)
		}
		for h, r := range s.ros {
			if time.Since(r.used) > time.Minute {
				r.v.Close()
				delete(s.ros, h)
			}
		}
		s.mu.Unlock()
		for _, g := range gws {
			g.mu.Lock()
			idle := time.Since(g.lastUse) > s.cfg.GatewayIdle
			renew := time.Until(g.lease.Expires) < s.cfg.LeaseTTL/2
			g.mu.Unlock()
			if idle {
				s.closeGateway(ctx, g)
				continue
			}
			if renew {
				if l, err := s.Meta.RenewLease(ctx, g.fsID, g.branch, g.lease.Token, s.cfg.LeaseTTL); err == nil {
					g.mu.Lock()
					g.lease = l
					g.mu.Unlock()
					_ = s.Meta.HeartbeatMount(ctx, g.mountID, g.base())
				} else {
					slog.Warn("gateway lease lost", "fs", g.fsID, "branch", g.branch, "err", err)
					s.closeGateway(ctx, g)
				}
			}
		}
		if n, err := s.Meta.ExpireMounts(ctx, s.cfg.MountTTL); err == nil && n > 0 {
			obs.ActiveLeases.Add(ctx, "mounts", -n)
		}
		cancel()
	}
}
