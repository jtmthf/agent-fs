// Package gc implements mark-and-sweep garbage collection of immutable
// objects.
//
// Safety argument (see docs/architecture.md#garbage-collection):
//
//  1. Mark: every root that must be retained (all snapshot rows, which
//     include every branch head, plus active mount pins and explicit pins)
//     is traversed and the set of live standalone objects and live packs
//     computed. Shared subtrees are visited once.
//  2. Sweep: an object not in the live set is deleted only if (a) it was
//     written before markStart-grace, and (b) its blob-index rows were not
//     touched since that cutoff, checked and removed atomically in
//     PostgreSQL before the object is deleted.
//
// A commit that publishes after markStart references only (i) objects it
// uploaded itself, which are younger than the grace window because publish
// rejects commits older than MaxCommitAge < grace; (ii) objects it reused
// through dedup Lookup, which touched their index rows; or (iii) unchanged
// subtrees of its parent, which is the current branch head (enforced by
// compare-and-swap) and therefore a live root at markStart. Correctness
// does not depend on synchronous distributed reference counting.
package gc

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/internal/meta"
	"agentfs/internal/objects"
	"agentfs/internal/obs"
	"agentfs/internal/storage"
)

type Options struct {
	DryRun     bool
	Grace      time.Duration // objects younger than this are never swept
	MountTTL   time.Duration // mounts without a heartbeat for this long don't pin
	Quarantine bool          // move swept objects under t/<tenant>/q/ instead of deleting
	// KeepCheckpoints prunes unnamed checkpoint snapshots beyond the newest
	// N per filesystem before marking (0 = no pruning).
	KeepCheckpoints int
}

type Report struct {
	Run               meta.GCRun `json:"run"`
	PrunedSnapshots   int64      `json:"pruned_checkpoints"`
	Roots             int        `json:"roots"`
	DirsVisited       int        `json:"dirs_visited"`
	LiveObjects       int        `json:"live_objects"`
	LivePacks         int        `json:"live_packs"`
	StoredObjects     int        `json:"stored_objects"`
	StoredPacks       int        `json:"stored_packs"`
	StoredBytes       int64      `json:"stored_bytes"`
	Garbage           int        `json:"garbage_candidates"`
	GarbageBytes      int64      `json:"garbage_bytes"`
	SkippedYoung      int        `json:"skipped_young"`
	SkippedTouched    int        `json:"skipped_recently_touched"`
	Swept             int        `json:"swept"`
	SweptBytes        int64      `json:"swept_bytes"`
	UnindexedOrphans  int        `json:"unindexed_orphans"`
	DanglingIndexRows int        `json:"dangling_index_rows"`
	MarkTime          string     `json:"mark_time"`
	SweepTime         string     `json:"sweep_time"`
}

type Collector struct {
	Meta   *meta.Store
	Store  storage.Store
	Env    *engine.Env // tenant-scoped
	Tenant string
}

type liveSet struct {
	mu      sync.Mutex
	objects map[core.Hash]bool // standalone objects
	packs   map[core.Hash]bool
	visited map[core.Hash]bool // metadata objects already traversed
	dirs    int
	sizes   map[core.Hash][2]int64 // optional: logical, stored size per object
}

func (l *liveSet) addRef(r core.Ref) {
	if l.sizes != nil {
		l.sizes[r.Hash] = [2]int64{int64(r.Size), int64(r.Stored)}
	}
	if r.Packed() {
		l.packs[r.Pack] = true
	} else {
		l.objects[r.Hash] = true
	}
}

// Run performs one collection.
func (c *Collector) Run(ctx context.Context, o Options) (*Report, error) {
	ctx, span := obs.Span(ctx, "gc.run")
	defer span.End()
	if o.Grace <= 0 {
		o.Grace = time.Hour
	}
	if o.MountTTL <= 0 {
		o.MountTTL = 2 * time.Minute
	}
	run, err := c.Meta.StartGCRun(ctx, c.Tenant, o.DryRun)
	if err != nil {
		return nil, err
	}
	rep := &Report{Run: run}
	finish := func(err error) (*Report, error) {
		if err != nil {
			s := err.Error()
			rep.Run.Error = &s
		}
		rep.Run.Roots = int64(rep.Roots)
		rep.Run.LiveObjects = int64(rep.LiveObjects)
		rep.Run.LivePacks = int64(rep.LivePacks)
		rep.Run.SweptObjects = int64(rep.Swept)
		rep.Run.SweptBytes = rep.SweptBytes
		_ = c.Meta.FinishGCRun(context.Background(), rep.Run)
		obs.GCStats.Add(ctx, "runs", 1)
		obs.GCStats.Add(ctx, "swept_objects", int64(rep.Swept))
		obs.GCStats.Add(ctx, "swept_bytes", rep.SweptBytes)
		return rep, err
	}

	// Retention: prune old unnamed checkpoints first.
	if o.KeepCheckpoints > 0 && !o.DryRun {
		fss, err := c.Meta.ListFilesystems(ctx, c.Tenant)
		if err != nil {
			return finish(err)
		}
		for _, f := range fss {
			keep := o.KeepCheckpoints
			if f.Config.KeepCheckpoints > 0 {
				keep = f.Config.KeepCheckpoints
			}
			n, err := c.Meta.PruneCheckpoints(ctx, f.ID, keep)
			if err != nil {
				return finish(err)
			}
			rep.PrunedSnapshots += n
		}
	}

	markStart := time.Now()
	cutoff := markStart.Add(-o.Grace)
	roots, err := c.Meta.LiveRoots(ctx, c.Tenant, o.MountTTL)
	if err != nil {
		return finish(err)
	}
	rep.Roots = len(roots)
	live := &liveSet{objects: map[core.Hash]bool{}, packs: map[core.Hash]bool{}, visited: map[core.Hash]bool{}}
	for _, r := range roots {
		if err := c.mark(ctx, live, r); err != nil {
			// Never sweep after an incomplete mark.
			return finish(fmt.Errorf("mark root %s: %w", r.Short(), err))
		}
	}
	rep.DirsVisited = live.dirs
	rep.LiveObjects = len(live.objects)
	rep.LivePacks = len(live.packs)
	rep.MarkTime = time.Since(markStart).String()

	sweepStart := time.Now()
	type cand struct {
		key  string
		h    core.Hash
		pack bool
		size int64
	}
	var cands []cand
	prefix := objects.TenantPrefix(c.Tenant)
	err = c.Store.List(ctx, prefix, func(oi storage.ObjectInfo) error {
		rest := strings.TrimPrefix(oi.Key, prefix)
		var isPack bool
		switch {
		case strings.HasPrefix(rest, "o/"):
		case strings.HasPrefix(rest, "p/"):
			isPack = true
		default:
			return nil // quarantine or unknown
		}
		name := rest[strings.LastIndex(rest, "/")+1:]
		h, err := core.ParseHash(name)
		if err != nil {
			return nil
		}
		rep.StoredBytes += oi.Size
		if isPack {
			rep.StoredPacks++
			if live.packs[h] {
				return nil
			}
		} else {
			rep.StoredObjects++
			if live.objects[h] {
				return nil
			}
		}
		rep.Garbage++
		rep.GarbageBytes += oi.Size
		if oi.Modified.After(cutoff) {
			rep.SkippedYoung++
			return nil
		}
		cands = append(cands, cand{oi.Key, h, isPack, oi.Size})
		return nil
	})
	if err != nil {
		return finish(err)
	}
	if o.DryRun {
		rep.SweepTime = time.Since(sweepStart).String()
		return finish(nil)
	}
	var mu sync.Mutex
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(16)
	for _, cd := range cands {
		cd := cd
		g.Go(func() error {
			var claimed bool
			var err error
			if cd.pack {
				claimed, err = c.Meta.ClaimPack(gctx, c.Tenant, cd.h, cutoff)
			} else {
				claimed, err = c.Meta.ClaimStandalone(gctx, c.Tenant, cd.h, cutoff)
				if err == nil && !claimed {
					// No claimable row: either touched recently (keep) or
					// never indexed (an upload that crashed before
					// registering; safe to delete since nothing can find it).
					var exists bool
					exists, err = c.indexed(gctx, cd.h)
					if err == nil && !exists {
						claimed = true
						mu.Lock()
						rep.UnindexedOrphans++
						mu.Unlock()
					}
				}
			}
			if err != nil {
				return err
			}
			if !claimed {
				mu.Lock()
				rep.SkippedTouched++
				mu.Unlock()
				return nil
			}
			if o.Quarantine {
				data, err := c.Store.Get(gctx, cd.key)
				if err != nil {
					return err
				}
				qkey := prefix + "q/" + strings.TrimPrefix(cd.key, prefix)
				if err := c.Store.Put(gctx, qkey, data); err != nil {
					return err
				}
			}
			if err := c.Store.Delete(gctx, cd.key); err != nil {
				return err
			}
			mu.Lock()
			rep.Swept++
			rep.SweptBytes += cd.size
			if o.Quarantine {
				rep.Run.Quarantined++
			}
			mu.Unlock()
			return nil
		})
	}
	err = g.Wait()
	rep.SweepTime = time.Since(sweepStart).String()
	slog.Info("gc finished", "tenant", c.Tenant, "roots", rep.Roots, "live_objects", rep.LiveObjects, "live_packs", rep.LivePacks,
		"swept", rep.Swept, "swept_bytes", rep.SweptBytes, "skipped_young", rep.SkippedYoung)
	return finish(err)
}

func (c *Collector) indexed(ctx context.Context, h core.Hash) (bool, error) {
	m, err := meta.BlobIndex{S: c.Meta}.Lookup(ctx, c.Tenant, []core.Hash{h})
	if err != nil {
		return false, err
	}
	_, ok := m[h]
	return ok, nil
}

// mark traverses one root.
func (c *Collector) mark(ctx context.Context, live *liveSet, root core.Hash) error {
	live.mu.Lock()
	if live.visited[root] {
		live.mu.Unlock()
		return nil
	}
	live.visited[root] = true
	live.objects[root] = true
	live.mu.Unlock()
	r, err := c.Env.LoadRoot(ctx, root)
	if err != nil {
		return err
	}
	if !r.Links.Hash.IsZero() {
		if err := c.markMeta(ctx, live, r.Links); err != nil {
			return err
		}
	}
	return c.markMeta(ctx, live, r.Tree)
}

func (c *Collector) markMeta(ctx context.Context, live *liveSet, ref core.Ref) error {
	live.mu.Lock()
	live.addRef(ref)
	if live.visited[ref.Hash] {
		live.mu.Unlock()
		return nil
	}
	live.visited[ref.Hash] = true
	live.mu.Unlock()
	b, err := c.Env.Reader.Load(ctx, ref, objects.KindMeta)
	if err != nil {
		return err
	}
	if len(b) > 0 && b[0] == core.KindDir {
		live.mu.Lock()
		live.dirs++
		live.mu.Unlock()
	}
	children, chunks, err := core.ObjectRefs(b)
	if err != nil {
		return err
	}
	live.mu.Lock()
	for _, ch := range chunks {
		live.addRef(ch)
	}
	live.mu.Unlock()
	if len(children) == 0 {
		return nil
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(8)
	for _, ch := range children {
		ch := ch
		g.Go(func() error { return c.markMeta(gctx, live, ch) })
	}
	return g.Wait()
}

// Verify checks that every object reachable from root exists in storage
// (used by tests and `afs fsck`). It returns the number of objects checked.
func Verify(ctx context.Context, env *engine.Env, st storage.Store, tenant string, root core.Hash) (int, error) {
	live := &liveSet{objects: map[core.Hash]bool{}, packs: map[core.Hash]bool{}, visited: map[core.Hash]bool{}}
	c := &Collector{Env: env, Tenant: tenant}
	if err := c.mark(ctx, live, root); err != nil {
		return 0, err
	}
	n := 0
	for h := range live.objects {
		if _, err := st.Stat(ctx, objects.ObjectKey(tenant, h)); err != nil {
			return n, fmt.Errorf("object %s: %w", h.Short(), err)
		}
		n++
	}
	for p := range live.packs {
		if _, err := st.Stat(ctx, objects.PackKey(tenant, p)); err != nil {
			return n, fmt.Errorf("pack %s: %w", p.Short(), err)
		}
		n++
	}
	return n, nil
}

// RefStats summarizes the objects reachable from a set of roots.
type RefStats struct {
	Roots         int   `json:"roots"`
	Objects       int   `json:"objects"`
	LogicalBytes  int64 `json:"unique_logical_bytes"` // after dedup, before compression
	StoredBytes   int64 `json:"unique_stored_bytes"`  // after dedup and compression
	Directories   int   `json:"directories"`
}

// Referenced walks every object reachable from roots (each shared object
// is counted once) and sums their sizes: the physical footprint of a set
// of snapshots, independent of other filesystems in the tenant.
func Referenced(ctx context.Context, env *engine.Env, roots []core.Hash) (RefStats, error) {
	c := &Collector{Env: env}
	live := &liveSet{objects: map[core.Hash]bool{}, packs: map[core.Hash]bool{}, visited: map[core.Hash]bool{}, sizes: map[core.Hash][2]int64{}}
	seen := map[core.Hash]bool{}
	st := RefStats{}
	for _, r := range roots {
		if seen[r] {
			continue
		}
		seen[r] = true
		st.Roots++
		if err := c.mark(ctx, live, r); err != nil {
			return st, err
		}
	}
	for _, sz := range live.sizes {
		st.Objects++
		st.LogicalBytes += sz[0]
		st.StoredBytes += sz[1]
	}
	st.Directories = live.dirs
	return st, nil
}
