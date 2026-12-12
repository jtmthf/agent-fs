package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"agentfs/internal/cache"
	"agentfs/internal/chunker"
	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/internal/objects"
	"agentfs/internal/obs"
	pb "agentfs/pkg/protocol/agentfs/v1"
)

// Mode is a filesystem operating mode.
type Mode string

const (
	// Immutable: read-only view of a committed snapshot or branch head.
	Immutable Mode = "immutable"
	// Checkpointed: writes are buffered locally and become remotely
	// durable at explicit or periodic checkpoints. A crash loses changes
	// since the last successful checkpoint.
	Checkpointed Mode = "checkpointed"
	// Durable: like checkpointed, but every durability barrier (fsync,
	// fdatasync, syncfs, explicit Barrier) publishes a commit before it is
	// acknowledged. Concurrent barriers are group-committed.
	Durable Mode = "durable"
)

// SessionOptions configures Open.
type SessionOptions struct {
	Filesystem string
	Ref        string // branch (writable modes) or branch/snapshot (immutable)
	Mode       Mode

	ClientID   string
	ClientName string
	ClientKind string

	CacheDir   string
	CacheBytes int64
	SpoolDir   string
	// CheckpointEvery auto-checkpoints dirty state (0 = never).
	CheckpointEvery time.Duration
	// Reader/engine overrides (nil = defaults derived from the fs config).
	Reader *objects.ReaderConfig
	Tune   func(*engine.Config)
}

// Session is an attachment of a filesystem to a client: the unit a mount
// or execution environment holds.
type Session struct {
	c      *Client
	opts   SessionOptions
	Env    *engine.Env
	Volume *engine.Volume
	FS     *pb.Filesystem
	Branch string // empty for snapshot mounts
	Disk   *cache.Disk
	Remote *RemoteObjects

	mu       sync.Mutex
	lease    *pb.LeaseResponse
	headID   string
	mountID  string
	fenced   error
	closed   bool
	stop     chan struct{}
	wg       sync.WaitGroup
	gc       groupCommit
	lastSnap *pb.Snapshot
}

// OpenStats records how long attaching took.
type OpenStats struct {
	Resolve time.Duration
	Lease   time.Duration
	Volume  time.Duration
	Total   time.Duration
}

// Open attaches a filesystem. Nothing is downloaded except the root object:
// data is hydrated lazily as it is accessed.
func (c *Client) Open(ctx context.Context, o SessionOptions) (*Session, OpenStats, error) {
	start := time.Now()
	var st OpenStats
	if o.Mode == "" {
		o.Mode = Checkpointed
	}
	if o.ClientID == "" {
		o.ClientID = uuid.NewString()
	}
	if o.ClientName == "" {
		h, _ := os.Hostname()
		o.ClientName = h
	}
	if o.CacheDir == "" {
		o.CacheDir = filepath.Join(os.TempDir(), "agentfs-cache")
	}
	if o.CacheBytes == 0 {
		o.CacheBytes = 10 << 30
	}
	rr, err := c.ResolveRef(ctx, o.Filesystem, o.Ref)
	if err != nil {
		return nil, st, err
	}
	st.Resolve = time.Since(start)
	s := &Session{c: c, opts: o, FS: rr.Filesystem, stop: make(chan struct{})}
	root, err := core.ParseHash(rr.Root)
	if err != nil {
		return nil, st, err
	}
	s.headID = rr.SnapshotId
	writable := o.Mode != Immutable
	if writable {
		if rr.Branch == nil {
			return nil, st, fmt.Errorf("writable mounts require a branch, %q is a snapshot", o.Ref)
		}
		s.Branch = rr.Branch.Name
		t := time.Now()
		l, err := c.Sessions.AcquireLease(ctx, connect.NewRequest(&pb.AcquireLeaseRequest{
			Filesystem: rr.Filesystem.Id, Branch: s.Branch, Holder: o.ClientName + "/" + o.ClientID, Mode: string(o.Mode)}))
		if err != nil {
			return nil, st, fmt.Errorf("acquire writer lease: %w", err)
		}
		st.Lease = time.Since(t)
		s.lease = l.Msg
		// The head may have moved between resolve and lease: use the head
		// returned under the lease.
		s.headID = l.Msg.Head.HeadId
		if root, err = core.ParseHash(l.Msg.Head.HeadRoot); err != nil {
			return nil, st, err
		}
	} else if rr.Branch != nil {
		s.Branch = rr.Branch.Name
	}

	t := time.Now()
	if err := s.initEnv(rr.Filesystem); err != nil {
		s.releaseLease()
		return nil, st, err
	}
	s.Volume, err = s.Env.OpenVolume(ctx, root, !writable)
	if err != nil {
		s.releaseLease()
		return nil, st, err
	}
	st.Volume = time.Since(t)
	m, err := c.Sessions.RegisterMount(ctx, connect.NewRequest(&pb.RegisterMountRequest{
		FsId: rr.Filesystem.Id, Branch: s.Branch, SnapshotId: rr.SnapshotId, Root: root.String(), Mode: string(o.Mode),
		ReadOnly: !writable, ClientId: o.ClientID, ClientName: o.ClientName, ClientKind: o.ClientKind}))
	if err != nil {
		s.Volume.Close()
		s.releaseLease()
		return nil, st, err
	}
	s.mountID = m.Msg.Id
	s.gc.s = s
	s.wg.Add(1)
	go s.background()
	st.Total = time.Since(start)
	obs.VersionLat.Observe(ctx, "mount", st.Total)
	return s, st, nil
}

func (s *Session) initEnv(f *pb.Filesystem) error {
	o := s.opts
	disk, err := cache.OpenDisk(filepath.Join(o.CacheDir, "t-"+f.TenantId), o.CacheBytes)
	if err != nil {
		return err
	}
	s.Disk = disk
	rc := objects.DefaultReaderConfig()
	if o.Reader != nil {
		rc = *o.Reader
	}
	s.Remote = &RemoteObjects{S: s.c.Sessions}
	rd := objects.NewReader(s.Remote, disk, rc)
	ec := engine.DefaultConfig()
	if cfg := f.Config; cfg != nil {
		if cfg.Chunker != "" {
			ch, err := chunker.Parse(cfg.Chunker)
			if err != nil {
				return err
			}
			ec.Chunker = ch
		}
		if cfg.InlineMax > 0 {
			ec.InlineMax = min(int(cfg.InlineMax), core.MaxInline)
		} else if cfg.InlineMax < 0 {
			ec.InlineMax = 0 // inlining disabled
		}
		if cfg.PackThreshold != 0 {
			ec.Writer.PackThreshold = max(int(cfg.PackThreshold), 0)
		}
		if cfg.Compress != nil {
			ec.Writer.Compress = *cfg.Compress
		}
	}
	if o.Tune != nil {
		o.Tune(&ec)
	}
	spool := o.SpoolDir
	if spool == "" {
		spool = filepath.Join(o.CacheDir, "spool")
	}
	s.Env, err = engine.NewEnv(rd, ec, spool)
	return err
}

func (s *Session) background() {
	defer s.wg.Done()
	renew := time.Hour
	if s.lease != nil {
		renew = time.Duration(s.lease.TtlMs) * time.Millisecond / 3
	}
	rt := time.NewTicker(renew)
	ht := time.NewTicker(20 * time.Second)
	var ct <-chan time.Time
	if s.opts.CheckpointEvery > 0 && s.lease != nil {
		t := time.NewTicker(s.opts.CheckpointEvery)
		defer t.Stop()
		ct = t.C
	}
	defer rt.Stop()
	defer ht.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-rt.C:
			s.renew()
		case <-ht.C:
			root, _ := s.Volume.Base()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if _, err := s.c.Sessions.HeartbeatMount(ctx, connect.NewRequest(&pb.HeartbeatMountRequest{MountId: s.mountID, Root: root.String()})); err != nil {
				slog.Warn("mount heartbeat failed", "err", err)
			}
			cancel()
		case <-ct:
			if s.Volume.Dirty() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
				if _, _, err := s.Checkpoint(ctx, "", "auto checkpoint"); err != nil {
					slog.Warn("auto checkpoint failed", "err", err)
				}
				cancel()
			}
		}
	}
}

func (s *Session) renew() {
	s.mu.Lock()
	l := s.lease
	s.mu.Unlock()
	if l == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	nl, err := s.c.Sessions.RenewLease(ctx, connect.NewRequest(&pb.LeaseRef{FsId: l.FsId, Branch: l.Branch, Token: l.Token}))
	if err != nil {
		if errors.Is(err, ErrStaleWriter) {
			s.mu.Lock()
			s.fenced = fmt.Errorf("writer lease lost: %w", err)
			s.mu.Unlock()
			slog.Error("writer lease lost; this session can no longer commit", "fs", l.FsId, "branch", l.Branch)
		} else {
			slog.Warn("lease renewal failed", "err", err)
		}
		return
	}
	s.mu.Lock()
	s.lease.ExpiresUnixMs = nl.Msg.ExpiresUnixMs
	s.mu.Unlock()
}

// Fenced reports whether this session lost its writer lease.
func (s *Session) Fenced() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fenced
}

// Checkpoint commits the working state and publishes it as the branch head
// (optionally also as a named snapshot). It returns the published snapshot
// (nil if there was nothing to commit and no name was requested).
func (s *Session) Checkpoint(ctx context.Context, name, message string) (*pb.Snapshot, engine.CommitResult, error) {
	if s.lease == nil {
		return nil, engine.CommitResult{}, engine.ErrReadOnly
	}
	if err := s.Fenced(); err != nil {
		return nil, engine.CommitResult{}, err
	}
	// Take a server-signed timestamp first: the publish must happen within
	// MaxCommitAge of it.
	tk, err := s.c.Sessions.CommitTicket(ctx, connect.NewRequest(&pb.CommitTicketRequest{FsId: s.FS.Id, Branch: s.Branch}))
	if err != nil {
		return nil, engine.CommitResult{}, err
	}
	var published *pb.Snapshot
	publish := func(ctx context.Context, root core.Hash, r *core.Root) error {
		s.mu.Lock()
		head, l := s.headID, s.lease
		s.mu.Unlock()
		resp, err := s.c.Sessions.Publish(ctx, connect.NewRequest(&pb.PublishRequest{
			FsId: s.FS.Id, Branch: s.Branch, Token: l.Token, Holder: l.Holder, ExpectedHead: head, Ticket: tk.Msg.Ticket,
			Root: root.String(), Name: name, Kind: "checkpoint", Message: message}))
		if err != nil {
			return err
		}
		published = resp.Msg.Snapshot
		s.mu.Lock()
		s.headID = resp.Msg.Snapshot.Id
		s.lastSnap = published
		s.mu.Unlock()
		return nil
	}
	res, err := s.Volume.Commit(ctx, publish)
	if err != nil {
		return nil, res, err
	}
	if res.Noop && name != "" {
		// Nothing changed: name the current head instead.
		root, _ := s.Volume.Base()
		if err := publish(ctx, root, nil); err != nil {
			return nil, res, err
		}
	}
	return published, res, nil
}

// Barrier makes all changes made before the call durable (durable mode
// fsync). Concurrent barriers share one commit.
func (s *Session) Barrier(ctx context.Context) error {
	if s.lease == nil {
		return nil
	}
	return s.gc.wait(ctx)
}

type groupCommit struct {
	s       *Session
	mu      sync.Mutex
	running bool
	waiters []chan error
}

func (g *groupCommit) wait(ctx context.Context) error {
	ch := make(chan error, 1)
	g.mu.Lock()
	g.waiters = append(g.waiters, ch)
	if !g.running {
		g.running = true
		go g.loop()
	}
	g.mu.Unlock()
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *groupCommit) loop() {
	for {
		g.mu.Lock()
		batch := g.waiters
		g.waiters = nil
		if len(batch) == 0 {
			g.running = false
			g.mu.Unlock()
			return
		}
		g.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		var err error
		if g.s.Volume.Dirty() {
			_, _, err = g.s.Checkpoint(ctx, "", "fsync")
		}
		cancel()
		for _, ch := range batch {
			ch <- err
		}
	}
}

// Mode returns the session's operating mode.
func (s *Session) Mode() Mode { return s.opts.Mode }

// Head returns the snapshot id of the last published head.
func (s *Session) Head() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.headID
}

func (s *Session) releaseLease() {
	if s.lease == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s.c.Sessions.ReleaseLease(ctx, connect.NewRequest(&pb.LeaseRef{FsId: s.lease.FsId, Branch: s.lease.Branch, Token: s.lease.Token}))
}

// Close detaches. For writable sessions a final checkpoint is taken unless
// discard is set (which abandons uncommitted changes).
func (s *Session) Close(ctx context.Context, discard bool) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	var err error
	if s.lease != nil && !discard && s.Volume.Dirty() && s.Fenced() == nil {
		_, _, err = s.Checkpoint(ctx, "", "checkpoint on unmount")
	}
	close(s.stop)
	s.wg.Wait()
	s.Volume.Close()
	s.releaseLease()
	if s.mountID != "" {
		s.c.Sessions.Unmount(ctx, connect.NewRequest(&pb.UnmountRequest{MountId: s.mountID}))
	}
	return err
}

// Abandon simulates a crash for tests: background work stops and nothing
// is committed or released (the lease expires on its own).
func (s *Session) Abandon() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	close(s.stop)
	s.wg.Wait()
	s.Volume.Close()
}
