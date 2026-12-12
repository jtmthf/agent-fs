package engine

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"time"

	"agentfs/internal/core"
	"agentfs/internal/objects"
	"agentfs/internal/obs"
)

// PublishFunc makes a new root visible (e.g. compare-and-swap of a branch
// head in PostgreSQL). It is called only after every object reachable from
// the root is durable. If it fails the volume keeps its uncommitted state.
type PublishFunc func(ctx context.Context, root core.Hash, r *core.Root) error

// CommitResult describes a completed commit.
type CommitResult struct {
	Root      core.Hash          `json:"root"`
	Parent    core.Hash          `json:"parent"`
	Noop      bool               `json:"noop"`
	Files     int                `json:"files_flushed"`
	Dirs      int                `json:"dirs_written"`
	Objects   objects.WriteStats `json:"objects"`
	CutTime   time.Duration      `json:"cut_ns"`
	FlushTime time.Duration      `json:"flush_ns"`
	Total     time.Duration      `json:"total_ns"`
}

type fileFix struct {
	n       *node
	gen     uint64
	content core.Content
	data    *fileData
}

type dirFix struct {
	n   *node
	ref core.Ref
}

// pendingChunk is a chunk discovered during the cut, awaiting dedup lookup.
type pendingChunk struct {
	hash core.Hash
	data []byte
	ext  *core.Extent // filled with the final ref
}

// Commit snapshots the working state into a new immutable root and calls
// publish. The volume lock is held only while the in-memory cut is taken
// (chunking dirty data and encoding dirty directories); uploads and the
// publish step run without blocking other filesystem operations.
func (v *Volume) Commit(ctx context.Context, publish PublishFunc) (CommitResult, error) {
	if v.readOnly {
		return CommitResult{}, ErrReadOnly
	}
	start := time.Now()
	ctx, span := obs.Span(ctx, "engine.commit")
	defer span.End()
	v.commitMu.Lock()
	defer v.commitMu.Unlock()

	w := objects.NewWriter(ctx, v.env.Reader.API(), v.env.Config.Writer)

	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return CommitResult{}, ErrClosed
	}
	parent := v.baseHash
	if !v.changed {
		v.mu.Unlock()
		return CommitResult{Root: parent, Parent: parent, Noop: true}, nil
	}
	cut, err := v.cutLocked(ctx, w)
	if err != nil {
		v.restoreLocked(cut)
		v.mu.Unlock()
		w.Flush() // drain background uploads; objects become GC-able orphans
		return CommitResult{}, err
	}
	v.mu.Unlock()
	cutDone := time.Now()

	ws, err := w.Flush()
	flushDone := time.Now()
	if err == nil {
		err = publish(ctx, cut.rootHash, cut.root)
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if err != nil {
		v.restoreLocked(cut)
		return CommitResult{}, fmt.Errorf("commit: %w", err)
	}
	v.applyLocked(cut)
	res := CommitResult{
		Root: cut.rootHash, Parent: parent, Files: len(cut.files), Dirs: len(cut.dirs),
		Objects: ws, CutTime: cutDone.Sub(start), FlushTime: flushDone.Sub(cutDone), Total: time.Since(start),
	}
	obs.VersionLat.Observe(ctx, "commit", res.Total)
	return res, nil
}

type cutState struct {
	files      []fileFix
	dirs       []dirFix
	linksDirty bool
	gen        uint64
	rootHash   core.Hash
	root       *core.Root
}

// cutLocked builds the new root. Directory rebuild flags are cleared
// optimistically (so modifications after the cut re-mark them); file
// overlays are kept until publish succeeds.
func (v *Volume) cutLocked(ctx context.Context, w *objects.Writer) (*cutState, error) {
	cut := &cutState{gen: v.gen, linksDirty: v.linksDirty}
	cfg := v.env.Config

	// 1. Chunk dirty file data.
	var pending []pendingChunk
	var pendingBytes int
	flushPending := func() error {
		if len(pending) == 0 {
			return nil
		}
		hs := make([]core.Hash, len(pending))
		for i := range pending {
			hs[i] = pending[i].hash
		}
		have, err := w.Lookup(ctx, hs)
		if err != nil {
			return err
		}
		for i := range pending {
			pc := &pending[i]
			if r, ok := have[pc.hash]; ok {
				pc.ext.Chunk = r
				w.MarkDedup(int64(len(pc.data)))
			} else {
				pc.ext.Chunk = w.Add(pc.hash, objects.KindChunk, pc.data)
			}
		}
		pending, pendingBytes = pending[:0], 0
		return nil
	}

	// Deterministic order keeps commits reproducible.
	files := make([]*node, 0, len(v.dirtyFiles))
	for n := range v.dirtyFiles {
		if n.attr.Nlink == 0 && !n.linked && n.parent == nil {
			continue // unlinked-but-open: not part of the namespace
		}
		if n.linked && n.attr.Nlink == 0 {
			continue
		}
		files = append(files, n)
	}
	sort.Slice(files, func(i, j int) bool { return files[i].attr.Ino < files[j].attr.Ino })

	type fileBuild struct {
		n       *node
		extents []*core.Extent
		inline  []byte
	}
	builds := make([]fileBuild, 0, len(files))
	for _, n := range files {
		if err := v.resolveContentLocked(ctx, n); err != nil {
			return cut, err
		}
		fb := fileBuild{n: n}
		size := n.attr.Size
		if size <= uint64(cfg.InlineMax) {
			buf := make([]byte, size)
			if err := v.readRangeLocked(ctx, n, buf, 0); err != nil {
				return cut, err
			}
			if !allZero(buf) || size == 0 {
				fb.inline = buf
			}
			builds = append(builds, fb)
			continue
		}
		kept, regions := v.planRechunk(n)
		for i := range kept {
			x := kept[i]
			fb.extents = append(fb.extents, &x)
		}
		for _, r := range regions {
			err := v.chunkRegion(ctx, n, r.s, r.e, func(off uint64, b []byte) error {
				if allZero(b) {
					return nil // hole
				}
				x := &core.Extent{Off: off}
				fb.extents = append(fb.extents, x)
				pending = append(pending, pendingChunk{hash: core.Sum(b), data: b, ext: x})
				pendingBytes += len(b)
				if pendingBytes >= 256<<20 {
					return flushPending()
				}
				return nil
			})
			if err != nil {
				return cut, err
			}
		}
		builds = append(builds, fb)
	}
	if err := flushPending(); err != nil {
		return cut, err
	}
	newContent := map[*node]core.Content{}
	for _, fb := range builds {
		var c core.Content
		if fb.inline != nil {
			c.Inline = fb.inline
		} else if len(fb.extents) > 0 {
			sort.Slice(fb.extents, func(i, j int) bool { return fb.extents[i].Off < fb.extents[j].Off })
			c.Extents = make([]core.Extent, len(fb.extents))
			for i, x := range fb.extents {
				c.Extents[i] = *x
			}
			if len(c.Extents) > cfg.ManifestExtents {
				c.Manifest = w.AddMeta(core.EncodeManifest(&core.Manifest{Extents: c.Extents}))
			}
		}
		newContent[fb.n] = c
		cut.files = append(cut.files, fileFix{n: fb.n, gen: fb.n.gen, content: c, data: fb.n.data})
	}
	contentOf := func(n *node) core.Content {
		if c, ok := newContent[n]; ok {
			return c
		}
		return n.content
	}

	// 2. Rebuild dirty directory nodes bottom-up.
	var build func(d *node) (core.Ref, error)
	build = func(d *node) (core.Ref, error) {
		if !d.rebuild && !d.base.Hash.IsZero() {
			return d.base, nil
		}
		if d.children == nil {
			return core.Ref{}, fmt.Errorf("internal: dirty directory %d not loaded", d.attr.Ino)
		}
		dn := &core.DirNode{Entries: make([]core.Entry, 0, len(d.children))}
		for name, c := range d.children {
			if c.linked {
				dn.Entries = append(dn.Entries, core.Entry{Name: name, Linked: true, Attr: core.Attr{Ino: c.attr.Ino, Type: c.attr.Type}})
				continue
			}
			e := core.Entry{Name: name, Attr: c.attr}
			e.Attr.Nlink = 1
			switch c.attr.Type {
			case core.TypeReg:
				e.Content = contentOf(c)
				if !e.Content.Manifest.Hash.IsZero() {
					e.Content.Extents = nil
				}
			case core.TypeDir:
				// Persist the directory's link count so unloaded
				// directories report it without being fetched.
				if c.children != nil {
					e.Attr.Nlink = uint32(2 + c.nsub)
				} else {
					e.Attr.Nlink = max(c.attr.Nlink, 2)
				}
				ref, err := build(c)
				if err != nil {
					return core.Ref{}, err
				}
				e.Subtree = ref
			}
			dn.Entries = append(dn.Entries, e)
		}
		dn.Sort()
		ref := w.AddMeta(core.EncodeDir(dn))
		cut.dirs = append(cut.dirs, dirFix{n: d, ref: ref})
		return ref, nil
	}
	treeRef, err := build(v.root)
	if err != nil {
		return cut, err
	}

	// 3. Link table.
	linksRef := v.base.Links
	if v.linksDirty {
		lt, err := v.buildLinksLocked(ctx, contentOf)
		if err != nil {
			return cut, err
		}
		if len(lt.Inodes) == 0 {
			linksRef = core.Ref{}
		} else {
			linksRef = w.AddMeta(core.EncodeLinks(lt))
		}
	}

	// 4. Root.
	root := &core.Root{
		RootAttr: v.root.attr,
		Tree:     treeRef,
		Links:    linksRef,
		NextIno:  v.nextIno,
		Stats:    v.stats,
		Parent:   v.baseHash,
		Time:     now(),
	}
	rb := core.EncodeRoot(root)
	cut.rootHash = core.Sum(rb)
	cut.root = root
	w.Add(cut.rootHash, objects.KindRoot, rb)

	// Optimistically clear directory flags; restoreLocked undoes this.
	for _, df := range cut.dirs {
		df.n.rebuild = false
		df.n.base = df.ref
	}
	v.linksDirty = false
	return cut, nil
}

func (v *Volume) buildLinksLocked(ctx context.Context, contentOf func(*node) core.Content) (*core.LinkTable, error) {
	if v.baseLinks == nil && !v.base.Links.Hash.IsZero() {
		lt, err := v.env.loadLinks(ctx, v.base.Links)
		if err != nil {
			return nil, err
		}
		v.baseLinks = map[core.Ino]*core.LinkedInode{}
		for i := range lt.Inodes {
			v.baseLinks[lt.Inodes[i].Attr.Ino] = &lt.Inodes[i]
		}
	}
	lt := &core.LinkTable{}
	seen := map[core.Ino]bool{}
	for ino, n := range v.byIno {
		if !n.linked {
			continue
		}
		seen[ino] = true
		if n.attr.Nlink == 0 {
			continue
		}
		c := contentOf(n)
		if !c.Manifest.Hash.IsZero() {
			c.Extents = nil
		}
		lt.Inodes = append(lt.Inodes, core.LinkedInode{Attr: n.attr, Content: c})
	}
	for ino, li := range v.baseLinks {
		if !seen[ino] {
			lt.Inodes = append(lt.Inodes, *li)
		}
	}
	lt.Sort()
	return lt, nil
}

// restoreLocked re-marks everything a failed commit had cleared.
func (v *Volume) restoreLocked(cut *cutState) {
	if cut == nil {
		return
	}
	for _, df := range cut.dirs {
		df.n.rebuild = true
	}
	if cut.linksDirty {
		v.linksDirty = true
	}
	v.changed = true
}

// applyLocked installs a published cut as the new base.
func (v *Volume) applyLocked(cut *cutState) {
	for _, ff := range cut.files {
		n := ff.n
		if n.gen != ff.gen || n.data != ff.data {
			continue // modified after the cut: keep the overlay on the old base
		}
		n.content = ff.content
		n.manifest = true
		n.data.close()
		n.data = nil
		n.dirty = false
		delete(v.dirtyFiles, n)
	}
	if v.baseLinks != nil {
		// Refresh the cached base link table from materialised state lazily:
		// unmaterialised entries are unchanged, materialised ones win.
	}
	v.baseHash = cut.rootHash
	v.base = cut.root
	v.changed = v.gen != cut.gen
}

func (v *Volume) resolveContentLocked(ctx context.Context, n *node) error {
	if n.manifest {
		return nil
	}
	return v.resolveContent(ctx, n)
}

// planRechunk splits a dirty file's committed extents into those that can
// be reused unchanged and the byte regions that must be re-chunked.
func (v *Volume) planRechunk(n *node) (kept []core.Extent, regions []iv) {
	size := n.attr.Size
	d := n.data
	baseLim := size
	var dirty ivset
	if d != nil {
		baseLim = d.baseLim
		dirty = d.dirty
	}
	if len(n.content.Inline) > 0 {
		// Formerly-inline files are small: rewrite them whole.
		return nil, []iv{{0, size}}
	}
	var need ivset
	for _, r := range dirty {
		need.add(r.s, min(r.e, size))
	}
	for _, x := range n.content.Extents {
		if x.Off >= baseLim {
			continue // truncated away
		}
		overl := false
		if i, in := dirty.find(x.Off); in || (i < len(dirty) && dirty[i].s < x.End()) {
			overl = true
		}
		if !overl && x.End() <= baseLim {
			kept = append(kept, x)
			continue
		}
		// Affected: re-chunk its still-visible part together with the edit.
		need.add(x.Off, min(x.End(), baseLim))
	}
	// Kept extents must not intersect regions (a region may have grown to
	// cover a neighbour through merging).
	out := kept[:0]
	for _, x := range kept {
		if i, in := need.find(x.Off); in || (i < len(need) && need[i].s < x.End()) {
			need.add(x.Off, x.End())
			continue
		}
		out = append(out, x)
	}
	return out, need
}

// chunkRegion streams file range [s, e) through the chunker.
func (v *Volume) chunkRegion(ctx context.Context, n *node, s, e uint64, emit func(off uint64, b []byte) error) error {
	ch := v.env.Config.Chunker
	window := max(ch.Max()*2, 8<<20)
	var buf []byte
	pos := s    // next file offset to read into buf
	bufOff := s // file offset of buf[0]
	for {
		if pos < e && len(buf) < window {
			k := min(uint64(window-len(buf)), e-pos)
			grow := make([]byte, k)
			if err := v.readRangeLocked(ctx, n, grow, pos); err != nil {
				return err
			}
			buf = append(buf, grow...)
			pos += k
		}
		final := pos >= e
		if len(buf) == 0 {
			return nil
		}
		cut := ch.Next(buf, final)
		if cut == 0 {
			continue // need more data (only when !final)
		}
		chunk := make([]byte, cut)
		copy(chunk, buf[:cut])
		if err := emit(bufOff, chunk); err != nil {
			return err
		}
		buf = buf[cut:]
		bufOff += uint64(cut)
	}
}

// readRangeLocked reads file bytes (spool, committed chunks or zeros),
// fetching committed chunks synchronously. Caller holds v.mu.
func (v *Volume) readRangeLocked(ctx context.Context, n *node, p []byte, off uint64) error {
	var remote []remoteSeg
	if err := v.readPlanLocked(n, p, off, &remote); err != nil {
		return err
	}
	for _, s := range remote {
		got, err := v.env.Reader.ReadAt(ctx, s.ref, s.dst, s.coff)
		if err != nil {
			return err
		}
		clear(s.dst[got:])
	}
	return nil
}

var zeroPage = make([]byte, 64<<10)

func allZero(b []byte) bool {
	for len(b) > 0 {
		k := min(len(b), len(zeroPage))
		if !bytes.Equal(b[:k], zeroPage[:k]) {
			return false
		}
		b = b[k:]
	}
	return true
}
