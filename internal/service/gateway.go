package service

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/internal/meta"
	"agentfs/internal/obs"
)

// gateway is a server-side writable volume for one branch. It holds the
// branch's writer lease while active, so programmatic writes are
// serialised with each other and fenced against clients. Every mutating
// call commits before returning: API writes are durable when acknowledged.
type gateway struct {
	fsID, branch string
	tenant       string
	vol          *engine.Volume
	lease        meta.Lease
	mountID      string
	headID       string
	generation   int64

	mu      sync.Mutex // serialises mutations+commit
	lastUse time.Time
	closed  bool
}

func (g *gateway) base() core.Hash {
	h, _ := g.vol.Base()
	return h
}

func gwKey(fsID, branch string) string { return fsID + "/" + branch }

func (s *Service) getGateway(fsID, branch string) *gateway {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gws[gwKey(fsID, branch)]
}

// openGateway returns the gateway for a branch, creating it (and taking the
// writer lease) if needed.
func (s *Service) openGateway(ctx context.Context, f meta.Filesystem, branch string) (*gateway, error) {
	if g := s.getGateway(f.ID, branch); g != nil {
		return g, nil
	}
	holder := "gateway:" + s.cfg.ServerID
	l, err := s.Meta.AcquireLease(ctx, f.ID, branch, holder, "gateway", s.cfg.LeaseTTL)
	if err != nil {
		return nil, fmt.Errorf("branch %q: %w", branch, err)
	}
	b, err := s.Meta.GetBranch(ctx, f.ID, branch)
	if err != nil {
		s.Meta.ReleaseLease(ctx, f.ID, branch, l.Token)
		return nil, err
	}
	env, err := s.Env(f.TenantID, f.Config)
	if err != nil {
		s.Meta.ReleaseLease(ctx, f.ID, branch, l.Token)
		return nil, err
	}
	v, err := env.OpenVolume(ctx, b.HeadRoot, false)
	if err != nil {
		s.Meta.ReleaseLease(ctx, f.ID, branch, l.Token)
		return nil, err
	}
	br := branch
	m, err := s.RegisterMount(ctx, Principal{Tenant: f.TenantID, Access: meta.AccessWrite, Actor: holder},
		meta.Mount{FsID: f.ID, Branch: &br, Root: b.HeadRoot, Mode: "gateway"}, holder, "gateway")
	if err != nil {
		v.Close()
		s.Meta.ReleaseLease(ctx, f.ID, branch, l.Token)
		return nil, err
	}
	g := &gateway{fsID: f.ID, branch: branch, tenant: f.TenantID, vol: v, lease: l, mountID: m.ID, headID: b.HeadID,
		generation: b.Generation, lastUse: time.Now()}
	s.mu.Lock()
	if old, ok := s.gws[gwKey(f.ID, branch)]; ok {
		s.mu.Unlock()
		v.Close()
		s.Meta.DeleteMount(ctx, m.ID)
		return old, nil
	}
	s.gws[gwKey(f.ID, branch)] = g
	s.mu.Unlock()
	// Forward namespace events to branch-level subscribers.
	events, _ := v.Watch("/")
	go func() {
		for e := range events {
			s.hub.publish(gwKey(f.ID, branch), e)
		}
	}()
	obs.ActiveLeases.Add(ctx, "gateways", 1)
	return g, nil
}

func (s *Service) closeGateway(ctx context.Context, g *gateway) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	if g.vol.Dirty() {
		_, _ = s.commitLocked(ctx, g, "gateway", "checkpoint on close")
	}
	g.closed = true
	g.vol.Close()
	_ = s.Meta.ReleaseLease(ctx, g.fsID, g.branch, g.lease.Token)
	_ = s.Meta.DeleteMount(ctx, g.mountID)
	s.mu.Lock()
	if s.gws[gwKey(g.fsID, g.branch)] == g {
		delete(s.gws, gwKey(g.fsID, g.branch))
	}
	s.mu.Unlock()
	obs.ActiveLeases.Add(ctx, "gateways", -1)
}

func (s *Service) closeGatewaysFor(ctx context.Context, fsID string) {
	s.mu.Lock()
	var gs []*gateway
	for _, g := range s.gws {
		if g.fsID == fsID {
			gs = append(gs, g)
		}
	}
	s.mu.Unlock()
	for _, g := range gs {
		s.closeGateway(ctx, g)
	}
}

func (s *Service) commitGateway(ctx context.Context, g *gateway, actor, msg string) (*meta.PublishResult, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return s.commitLocked(ctx, g, actor, msg)
}

func (s *Service) commitLocked(ctx context.Context, g *gateway, actor, msg string) (*meta.PublishResult, error) {
	var res *meta.PublishResult
	started := time.Now()
	_, err := g.vol.Commit(ctx, func(ctx context.Context, root core.Hash, r *core.Root) error {
		if err := s.checkQuota(ctx, g.tenant, g.fsID, g.branch, r.Stats); err != nil {
			return err
		}
		head := g.headID
		pr, err := s.Meta.Publish(ctx, meta.PublishRequest{
			FsID: g.fsID, Branch: g.branch, ExpectedHead: &head, Token: g.lease.Token, Holder: g.lease.Holder,
			Root: root, Stats: r.Stats, Kind: "checkpoint", Author: actor, Message: msg,
			StartedAt: started, MaxAge: s.cfg.MaxCommitAge,
		})
		if err != nil {
			return err
		}
		res = &pr
		return nil
	})
	if err != nil {
		return nil, err
	}
	if res != nil {
		g.headID = res.Snapshot.ID
		g.generation = res.Generation
		_ = s.Meta.HeartbeatMount(ctx, g.mountID, res.Snapshot.Root)
	}
	return res, nil
}

// readVolume returns a volume for reading ref: the live gateway volume for
// an active branch, otherwise a cached read-only volume of the root.
func (s *Service) readVolume(ctx context.Context, p Principal, fsName, ref string) (*engine.Volume, ResolvedRef, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessRead)
	if err != nil {
		return nil, ResolvedRef{}, err
	}
	rr, err := s.ResolveRef(ctx, f, ref)
	if err != nil {
		return nil, rr, err
	}
	if rr.Branch != nil {
		if g := s.getGateway(f.ID, rr.Branch.Name); g != nil {
			g.mu.Lock()
			g.lastUse = time.Now()
			g.mu.Unlock()
			return g.vol, rr, nil
		}
	}
	s.mu.Lock()
	if r, ok := s.ros[rr.Root]; ok {
		r.used = time.Now()
		s.mu.Unlock()
		return r.v, rr, nil
	}
	s.mu.Unlock()
	env, err := s.Env(p.Tenant, f.Config)
	if err != nil {
		return nil, rr, err
	}
	v, err := env.OpenVolume(ctx, rr.Root, true)
	if err != nil {
		return nil, rr, err
	}
	s.mu.Lock()
	if r, ok := s.ros[rr.Root]; ok {
		s.mu.Unlock()
		v.Close()
		return r.v, rr, nil
	}
	s.ros[rr.Root] = &roVolume{v: v, used: time.Now()}
	s.mu.Unlock()
	return v, rr, nil
}

// FileInfo describes one file for the API.
type FileInfo struct {
	Path    string `json:"path"`
	Name    string `json:"name"`
	Type    string `json:"type"`
	Size    uint64 `json:"size"`
	Mode    uint32 `json:"mode"`
	Uid     uint32 `json:"uid"`
	Gid     uint32 `json:"gid"`
	Mtime   int64  `json:"mtime_ns"`
	Ino     uint64 `json:"ino"`
	Nlink   uint32 `json:"nlink"`
	Target  string `json:"target,omitempty"`
	Version string `json:"version"` // changes whenever the inode changes
}

func toInfo(p string, a engine.Attr) FileInfo {
	return FileInfo{Path: p, Name: path.Base(p), Type: a.Type.String(), Size: a.Size, Mode: a.Mode, Uid: a.Uid, Gid: a.Gid,
		Mtime: a.Mtime, Ino: uint64(a.Ino), Nlink: a.Nlink, Target: a.Target, Version: fmt.Sprintf("%d.%d", a.Ino, a.Ctime)}
}

func cleanPath(p string) string { return path.Clean("/" + p) }

func (s *Service) Stat(ctx context.Context, p Principal, fsName, ref, fp string) (FileInfo, error) {
	v, _, err := s.readVolume(ctx, p, fsName, ref)
	if err != nil {
		return FileInfo{}, err
	}
	_, a, err := v.Resolve(ctx, fp, false)
	if err != nil {
		return FileInfo{}, err
	}
	return toInfo(cleanPath(fp), a), nil
}

func (s *Service) ListDir(ctx context.Context, p Principal, fsName, ref, dir string) ([]FileInfo, error) {
	v, _, err := s.readVolume(ctx, p, fsName, ref)
	if err != nil {
		return nil, err
	}
	ino, a, err := v.Resolve(ctx, dir, true)
	if err != nil {
		return nil, err
	}
	if a.Type != core.TypeDir {
		return nil, syscall.ENOTDIR
	}
	ents, err := v.Readdir(ctx, ino)
	if err != nil {
		return nil, err
	}
	out := make([]FileInfo, 0, len(ents))
	for _, e := range ents {
		ea, err := v.Getattr(ctx, e.Ino)
		if err != nil {
			return nil, err
		}
		out = append(out, toInfo(path.Join(cleanPath(dir), e.Name), ea))
	}
	return out, nil
}

// ReadFile reads [off, off+n) (n<0: to end, bounded by maxRead).
func (s *Service) ReadFile(ctx context.Context, p Principal, fsName, ref, fp string, off, n int64) ([]byte, FileInfo, error) {
	v, _, err := s.readVolume(ctx, p, fsName, ref)
	if err != nil {
		return nil, FileInfo{}, err
	}
	_, a, err := v.Resolve(ctx, fp, true)
	if err != nil {
		return nil, FileInfo{}, err
	}
	if a.Type != core.TypeReg {
		return nil, FileInfo{}, syscall.EISDIR
	}
	if n < 0 {
		n = int64(a.Size) - off
	}
	b, err := v.ReadAtPath(ctx, fp, off, n)
	return b, toInfo(cleanPath(fp), a), err
}

// WriteArgs controls a programmatic write.
type WriteArgs struct {
	Mode               uint32
	MkdirAll           bool
	Append             bool
	Exclusive          bool
	ExpectedGeneration *int64  // branch generation must match
	ExpectedVersion    *string // file version must match ("" = must not exist)
	Message            string
}

// MutationResult reports the commit made by a mutating API call.
type MutationResult struct {
	File       *FileInfo `json:"file,omitempty"`
	SnapshotID string    `json:"snapshot_id"`
	Root       string    `json:"root"`
	Generation int64     `json:"generation"`
}

// mutate runs fn against the branch's gateway volume and commits.
func (s *Service) mutate(ctx context.Context, p Principal, fsName, branch string, expGen *int64, msg string, fn func(v *engine.Volume) error) (MutationResult, error) {
	f, err := s.fs(ctx, p, fsName, meta.AccessWrite)
	if err != nil {
		return MutationResult{}, err
	}
	if branch == "" {
		branch = f.DefaultBranch
	}
	g, err := s.openGateway(ctx, f, branch)
	if err != nil {
		return MutationResult{}, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return MutationResult{}, fmt.Errorf("gateway closed; retry")
	}
	g.lastUse = time.Now()
	if expGen != nil && *expGen != g.generation {
		return MutationResult{}, fmt.Errorf("%w: expected generation %d, current %d", meta.ErrConflict, *expGen, g.generation)
	}
	if err := fn(g.vol); err != nil {
		return MutationResult{}, err
	}
	res, err := s.commitLocked(ctx, g, p.Actor, msg)
	if err != nil {
		return MutationResult{}, err
	}
	out := MutationResult{SnapshotID: g.headID, Generation: g.generation, Root: g.base().String()}
	if res != nil {
		out.Root = res.Snapshot.Root.String()
	}
	return out, nil
}

func (s *Service) WriteFile(ctx context.Context, p Principal, fsName, branch, fp string, r io.Reader, a WriteArgs) (MutationResult, error) {
	var info FileInfo
	if a.Message == "" {
		a.Message = "write " + cleanPath(fp)
	}
	res, err := s.mutate(ctx, p, fsName, branch, a.ExpectedGeneration, a.Message, func(v *engine.Volume) error {
		if a.ExpectedVersion != nil {
			_, cur, err := v.Resolve(ctx, fp, true)
			switch {
			case errors.Is(err, syscall.ENOENT):
				if *a.ExpectedVersion != "" {
					return fmt.Errorf("%w: file does not exist", meta.ErrConflict)
				}
			case err != nil:
				return err
			default:
				if ver := toInfo(fp, cur).Version; ver != *a.ExpectedVersion {
					return fmt.Errorf("%w: file version %s, expected %q", meta.ErrConflict, ver, *a.ExpectedVersion)
				}
			}
		}
		attr, err := v.WriteFile(ctx, fp, r, engine.WriteOptions{Mode: a.Mode, MkdirAll: a.MkdirAll, Append: a.Append, Exclusive: a.Exclusive})
		if err != nil {
			return err
		}
		info = toInfo(cleanPath(fp), attr)
		return nil
	})
	if err == nil {
		res.File = &info
	}
	return res, err
}

func (s *Service) Mkdir(ctx context.Context, p Principal, fsName, branch, dir string, parents bool, mode uint32) (MutationResult, error) {
	if mode == 0 {
		mode = 0o755
	}
	return s.mutate(ctx, p, fsName, branch, nil, "mkdir "+cleanPath(dir), func(v *engine.Volume) error {
		if parents {
			return v.MkdirAll(ctx, dir, mode, 0, 0)
		}
		pd, name, err := v.ResolveParent(ctx, dir)
		if err != nil {
			return err
		}
		_, _, err = v.Create(ctx, pd, name, engine.NewInode{Type: core.TypeDir, Mode: mode}, true)
		return err
	})
}

func (s *Service) Remove(ctx context.Context, p Principal, fsName, branch, fp string, recursive bool, expGen *int64) (MutationResult, error) {
	if cleanPath(fp) == "/" {
		return MutationResult{}, syscall.EINVAL
	}
	return s.mutate(ctx, p, fsName, branch, expGen, "remove "+cleanPath(fp), func(v *engine.Volume) error {
		return v.Remove(ctx, fp, recursive)
	})
}

func (s *Service) Rename(ctx context.Context, p Principal, fsName, branch, from, to string, noReplace bool, expGen *int64) (MutationResult, error) {
	var flags uint32
	if noReplace {
		flags = engine.RenameNoReplace
	}
	return s.mutate(ctx, p, fsName, branch, expGen, fmt.Sprintf("rename %s -> %s", cleanPath(from), cleanPath(to)), func(v *engine.Volume) error {
		return v.RenamePath(ctx, from, to, flags)
	})
}

func (s *Service) Symlink(ctx context.Context, p Principal, fsName, branch, fp, target string) (MutationResult, error) {
	return s.mutate(ctx, p, fsName, branch, nil, "symlink "+cleanPath(fp), func(v *engine.Volume) error {
		pd, name, err := v.ResolveParent(ctx, fp)
		if err != nil {
			return err
		}
		_, _, err = v.Create(ctx, pd, name, engine.NewInode{Type: core.TypeSymlink, Target: target, Mode: 0o777}, true)
		return err
	})
}

// Glob matches paths against a pattern supporting *, ?, [..] within a path
// segment and ** across segments.
func (s *Service) Glob(ctx context.Context, p Principal, fsName, ref, pattern string, limit int) ([]FileInfo, error) {
	re, err := globRegexp(cleanPath(pattern))
	if err != nil {
		return nil, err
	}
	root := globRoot(cleanPath(pattern))
	return s.walkMatch(ctx, p, fsName, ref, root, limit, func(fp string, a engine.Attr) bool { return re.MatchString(fp) })
}

// SearchPaths finds paths under root whose path matches a regular
// expression.
func (s *Service) SearchPaths(ctx context.Context, p Principal, fsName, ref, root, expr string, limit int) ([]FileInfo, error) {
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, err
	}
	return s.walkMatch(ctx, p, fsName, ref, root, limit, func(fp string, a engine.Attr) bool { return re.MatchString(fp) })
}

func (s *Service) walkMatch(ctx context.Context, p Principal, fsName, ref, root string, limit int, match func(string, engine.Attr) bool) ([]FileInfo, error) {
	if limit <= 0 {
		limit = 10000
	}
	v, _, err := s.readVolume(ctx, p, fsName, ref)
	if err != nil {
		return nil, err
	}
	var out []FileInfo
	stop := errors.New("limit")
	err = v.Walk(ctx, root, func(fp string, a engine.Attr) error {
		if match(fp, a) {
			out = append(out, toInfo(fp, a))
			if len(out) >= limit {
				return stop
			}
		}
		return nil
	})
	if errors.Is(err, stop) || errors.Is(err, syscall.ENOENT) && len(out) == 0 && root != "/" {
		err = nil
	}
	return out, err
}

// GrepMatch is one matching line.
type GrepMatch struct {
	Path string `json:"path"`
	Line int    `json:"line"`
	Text string `json:"text"`
}

// Grep searches file contents (regular files up to maxFile bytes) under
// root, optionally restricted by a glob.
func (s *Service) Grep(ctx context.Context, p Principal, fsName, ref, root, expr, glob string, limit int) ([]GrepMatch, error) {
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, err
	}
	var gre *regexp.Regexp
	if glob != "" {
		if gre, err = globRegexp(cleanPath(glob)); err != nil {
			return nil, err
		}
	}
	if limit <= 0 {
		limit = 1000
	}
	v, _, err := s.readVolume(ctx, p, fsName, ref)
	if err != nil {
		return nil, err
	}
	const maxFile = 8 << 20
	var out []GrepMatch
	stop := errors.New("limit")
	err = v.Walk(ctx, root, func(fp string, a engine.Attr) error {
		if strings.Contains(fp, "/.git/") || strings.HasSuffix(fp, "/.git") {
			return engine.SkipDir
		}
		if a.Type != core.TypeReg || a.Size > maxFile || gre != nil && !gre.MatchString(fp) {
			return nil
		}
		data, err := v.ReadFile(ctx, fp, maxFile)
		if err != nil {
			return err
		}
		if bytes.IndexByte(data[:min(len(data), 8000)], 0) >= 0 {
			return nil // binary
		}
		sc := bufio.NewScanner(bytes.NewReader(data))
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		ln := 0
		for sc.Scan() {
			ln++
			if re.Match(sc.Bytes()) {
				out = append(out, GrepMatch{Path: fp, Line: ln, Text: truncate(sc.Text(), 400)})
				if len(out) >= limit {
					return stop
				}
			}
		}
		return nil
	})
	if errors.Is(err, stop) {
		err = nil
	}
	return out, err
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// Watch streams change events for a branch: namespace events from the
// gateway (whenever one is active) and commit events whenever the branch
// head moves (by any writer, including remote clients). Delivery is
// best-effort; consumers that need exact state re-read after a commit
// event. It returns when ctx is done.
func (s *Service) Watch(ctx context.Context, p Principal, fsName, branch, prefix string, emit func(engine.Event) error) error {
	f, err := s.fs(ctx, p, fsName, meta.AccessRead)
	if err != nil {
		return err
	}
	if branch == "" {
		branch = f.DefaultBranch
	}
	b, err := s.Meta.GetBranch(ctx, f.ID, branch)
	if err != nil {
		return err
	}
	lastGen := b.Generation
	events, cancel := s.hub.subscribe(gwKey(f.ID, branch), prefix)
	defer cancel()
	// Signal that the subscription is live (also flushes stream headers).
	if err := emit(engine.Event{Path: "/", Op: engine.EventReady}); err != nil {
		return err
	}
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case e := <-events:
			if err := emit(e); err != nil {
				return err
			}
		case <-t.C:
			b, err := s.Meta.GetBranch(ctx, f.ID, branch)
			if err != nil {
				return err
			}
			if b.Generation != lastGen {
				lastGen = b.Generation
				if err := emit(engine.Event{Path: "/", Op: engine.EventCommit}); err != nil {
					return err
				}
			}
		}
	}
}

// hub fans out events per branch.
type hub struct {
	mu   sync.Mutex
	subs map[string]map[*hubSub]struct{}
}

type hubSub struct {
	prefix string
	ch     chan engine.Event
}

func (h *hub) subscribe(key, prefix string) (<-chan engine.Event, func()) {
	prefix = "/" + strings.Trim(prefix, "/")
	sub := &hubSub{prefix: prefix, ch: make(chan engine.Event, 1024)}
	h.mu.Lock()
	if h.subs == nil {
		h.subs = map[string]map[*hubSub]struct{}{}
	}
	if h.subs[key] == nil {
		h.subs[key] = map[*hubSub]struct{}{}
	}
	h.subs[key][sub] = struct{}{}
	h.mu.Unlock()
	return sub.ch, func() {
		h.mu.Lock()
		delete(h.subs[key], sub)
		h.mu.Unlock()
	}
}

func (h *hub) publish(key string, e engine.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subs[key] {
		if sub.prefix != "/" && e.Path != sub.prefix && !strings.HasPrefix(e.Path, sub.prefix+"/") {
			continue
		}
		select {
		case sub.ch <- e:
		default: // slow subscriber: drop
		}
	}
}

// globRegexp translates a glob into an anchored regular expression.
func globRegexp(g string) (*regexp.Regexp, error) {
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(g); i++ {
		c := g[i]
		switch c {
		case '*':
			if i+1 < len(g) && g[i+1] == '*' {
				// "**/" matches zero or more directories.
				if i+2 < len(g) && g[i+2] == '/' {
					b.WriteString("(?:.*/)?")
					i += 2
				} else {
					b.WriteString(".*")
					i++
				}
			} else {
				b.WriteString("[^/]*")
			}
		case '?':
			b.WriteString("[^/]")
		case '[':
			j := strings.IndexByte(g[i:], ']')
			if j < 0 {
				return nil, fmt.Errorf("bad glob %q", g)
			}
			b.WriteString(g[i : i+j+1])
			i += j
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	return regexp.Compile(b.String())
}

// globRoot returns the longest wildcard-free directory prefix of a glob.
func globRoot(g string) string {
	parts := strings.Split(g, "/")
	var keep []string
	for _, p := range parts[:len(parts)-1] {
		if strings.ContainsAny(p, "*?[") {
			break
		}
		keep = append(keep, p)
	}
	r := strings.Join(keep, "/")
	if r == "" {
		return "/"
	}
	return r
}
