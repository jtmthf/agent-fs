// Package engine implements filesystem semantics over the immutable,
// content-addressed metadata model.
//
// A Volume is a view of one filesystem version. Read-only volumes serve a
// committed root directly. Writable volumes layer a mutable, lazily
// materialised inode graph over a base root: nothing is read until it is
// touched, unchanged subtrees keep pointing at their immutable directory
// nodes, and a commit rewrites only directory nodes on dirty paths
// (O(changed entries x depth)), producing a new root that structurally
// shares everything else with its parent.
package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"agentfs/internal/cache"
	"agentfs/internal/chunker"
	"agentfs/internal/core"
	"agentfs/internal/objects"
)

// Config tunes a Volume.
type Config struct {
	Chunker chunker.Chunker
	// InlineMax: files up to this size are stored inline in their
	// directory node.
	InlineMax int
	// ManifestExtents: files with more extents store them in a separate
	// manifest object.
	ManifestExtents int
	Writer          objects.WriterConfig
	// ReadAhead is the number of chunks prefetched on sequential reads.
	ReadAhead int
	// PrefetchDirs loads child directory nodes in the background when a
	// directory is listed (helps traversal workloads).
	PrefetchDirs bool
}

func DefaultConfig() Config {
	return Config{
		Chunker:         chunker.NewFastCDC(1 << 20),
		InlineMax:       2048,
		ManifestExtents: 64,
		Writer:          objects.DefaultWriterConfig(),
		ReadAhead:       4,
		PrefetchDirs:    true,
	}
}

// Env is shared by every Volume of a process: the object reader, decoded
// metadata caches and the spool directory for dirty file data.
type Env struct {
	Reader   *objects.Reader
	Config   Config
	SpoolDir string
	dirs     *cache.LRU[core.Hash, *core.DirNode]
}

func NewEnv(rd *objects.Reader, cfg Config, spoolDir string) (*Env, error) {
	if spoolDir == "" {
		spoolDir = filepath.Join(os.TempDir(), "agentfs-spool")
	}
	if err := os.MkdirAll(spoolDir, 0o700); err != nil {
		return nil, err
	}
	return &Env{
		Reader:   rd,
		Config:   cfg,
		SpoolDir: spoolDir,
		dirs: cache.NewLRU[core.Hash, *core.DirNode]("mem_dirnodes", 128<<20, 16,
			func(h core.Hash) uint64 { return binary.LittleEndian.Uint64(h[:8]) },
			func(d *core.DirNode) int64 { return int64(len(d.Entries))*160 + 64 }),
	}, nil
}

// LoadRoot fetches and decodes a root object.
func (e *Env) LoadRoot(ctx context.Context, h core.Hash) (*core.Root, error) {
	b, err := e.Reader.Load(ctx, core.Ref{Hash: h}, objects.KindRoot)
	if err != nil {
		return nil, fmt.Errorf("load root %s: %w", h.Short(), err)
	}
	return core.DecodeRoot(b)
}

// LoadDir fetches and decodes a directory node (shared, read-only).
func (e *Env) LoadDir(ctx context.Context, ref core.Ref) (*core.DirNode, error) {
	if d, ok := e.dirs.Get(ref.Hash); ok {
		return d, nil
	}
	b, err := e.Reader.Load(ctx, ref, objects.KindMeta)
	if err != nil {
		return nil, err
	}
	d, err := core.DecodeDir(b)
	if err != nil {
		return nil, err
	}
	e.dirs.Add(ref.Hash, d)
	return d, nil
}

func (e *Env) loadLinks(ctx context.Context, ref core.Ref) (*core.LinkTable, error) {
	b, err := e.Reader.Load(ctx, ref, objects.KindMeta)
	if err != nil {
		return nil, err
	}
	return core.DecodeLinks(b)
}

func (e *Env) loadManifest(ctx context.Context, ref core.Ref) ([]core.Extent, error) {
	b, err := e.Reader.Load(ctx, ref, objects.KindMeta)
	if err != nil {
		return nil, err
	}
	m, err := core.DecodeManifest(b)
	if err != nil {
		return nil, err
	}
	return m.Extents, nil
}

// EmptyRoot builds and stores the root of a new, empty filesystem.
func (e *Env) EmptyRoot(ctx context.Context, uid, gid uint32) (core.Hash, *core.Root, error) {
	w := objects.NewWriter(ctx, e.Reader.API(), e.Config.Writer)
	now := time.Now().UnixNano()
	tree := w.AddMeta(core.EncodeDir(&core.DirNode{}))
	root := &core.Root{
		RootAttr: core.Attr{Ino: core.RootIno, Type: core.TypeDir, Mode: 0o755, Uid: uid, Gid: gid, Mtime: now, Ctime: now},
		Tree:     tree,
		NextIno:  core.RootIno + 1,
		Time:     now,
	}
	b := core.EncodeRoot(root)
	h := core.Sum(b)
	w.Add(h, objects.KindRoot, b)
	if _, err := w.Flush(); err != nil {
		return core.Hash{}, nil, err
	}
	return h, root, nil
}

// node is one materialised inode.
type node struct {
	attr   core.Attr
	linked bool  // stored in the link table (nlink > 1 at some point)
	parent *node // nil for root, linked inodes and orphans
	name   string

	// Directories.
	children map[string]*node // nil until loaded
	nsub     int              // number of child directories (for nlink)
	base     core.Ref         // committed DirNode; valid while !rebuild
	rebuild  bool             // DirNode must be re-encoded at commit

	// Regular files.
	content  core.Content // committed content
	manifest bool         // content.Manifest has been resolved into Extents
	data     *fileData    // uncommitted writes, nil if clean

	dirty bool   // attr/content differ from the committed version
	gen   uint64 // bumped on every modification (commit fix-up)
	open  int    // open file handles
	kref  bool   // the kernel holds a reference (FUSE lookup count > 0)
}

// Volume is a mounted view of one filesystem version.
type Volume struct {
	env      *Env
	readOnly bool

	mu         sync.RWMutex
	baseHash   core.Hash
	base       *core.Root
	root       *node
	byIno      map[core.Ino]*node
	baseLinks  map[core.Ino]*core.LinkedInode // nil until loaded
	linksDirty bool
	nextIno    core.Ino
	stats      core.Stats
	gen        uint64
	dirtyFiles map[*node]struct{}
	spoolDir   string
	changed    bool // anything modified since base
	closed     bool
	watchers   watchers
	commitMu   sync.Mutex
}

var (
	ErrReadOnly = syscall.EROFS
	ErrClosed   = errors.New("volume closed")
)

// OpenVolume opens a view of the root rootHash.
func (e *Env) OpenVolume(ctx context.Context, rootHash core.Hash, readOnly bool) (*Volume, error) {
	r, err := e.LoadRoot(ctx, rootHash)
	if err != nil {
		return nil, err
	}
	v := &Volume{env: e, readOnly: readOnly, dirtyFiles: map[*node]struct{}{}}
	if !readOnly {
		v.spoolDir, err = os.MkdirTemp(e.SpoolDir, "vol-")
		if err != nil {
			return nil, err
		}
	}
	v.reset(rootHash, r)
	return v, nil
}

func (v *Volume) reset(h core.Hash, r *core.Root) {
	v.baseHash, v.base = h, r
	v.root = &node{attr: r.RootAttr, base: r.Tree}
	v.byIno = map[core.Ino]*node{core.RootIno: v.root}
	v.baseLinks = nil
	v.linksDirty = false
	v.nextIno = r.NextIno
	v.stats = r.Stats
	v.changed = false
}

// Close releases spool files.
func (v *Volume) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	v.closed = true
	for n := range v.dirtyFiles {
		n.data.close()
	}
	for _, n := range v.byIno {
		if n.data != nil {
			n.data.close()
		}
	}
	if v.spoolDir != "" {
		os.RemoveAll(v.spoolDir)
	}
	v.watchers.closeAll()
	return nil
}

func (v *Volume) ReadOnly() bool { return v.readOnly }

// Base returns the address of the committed root this volume is based on.
func (v *Volume) Base() (core.Hash, *core.Root) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.baseHash, v.base
}

// Dirty reports whether there are uncommitted changes.
func (v *Volume) Dirty() bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.changed
}

// Stats returns the live statistics of the working state.
func (v *Volume) Stats() core.Stats {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.stats
}

func (v *Volume) node(ino core.Ino) (*node, error) {
	n, ok := v.byIno[ino]
	if !ok {
		return nil, syscall.ESTALE
	}
	return n, nil
}

// loadDir materialises a directory's children. Caller holds v.mu (write
// lock, or read lock upgraded by the caller via ensureLoaded).
func (v *Volume) loadDir(ctx context.Context, n *node) error {
	if n.children != nil {
		return nil
	}
	if n.attr.Type != core.TypeDir {
		return syscall.ENOTDIR
	}
	n.children = map[string]*node{}
	if n.base.Hash.IsZero() {
		return nil
	}
	d, err := v.env.LoadDir(ctx, n.base)
	if err != nil {
		n.children = nil
		return err
	}
	var prefetch []core.Ref
	for i := range d.Entries {
		en := &d.Entries[i]
		var c *node
		if en.Linked {
			c, err = v.linkedNode(ctx, en.Attr.Ino)
			if err != nil {
				n.children = nil
				return err
			}
		} else {
			c = &node{attr: en.Attr, parent: n, name: en.Name, content: en.Content, base: en.Subtree}
			if c.attr.Type == core.TypeReg {
				c.manifest = c.content.Manifest.Hash.IsZero()
			}
			v.byIno[c.attr.Ino] = c
			if c.attr.Type == core.TypeDir && v.env.Config.PrefetchDirs {
				prefetch = append(prefetch, en.Subtree)
			}
		}
		if c.attr.Type == core.TypeDir {
			n.nsub++
		}
		n.children[en.Name] = c
	}
	if len(prefetch) > 0 {
		v.env.Reader.Prefetch(prefetch, objects.KindMeta)
	}
	return nil
}

func (v *Volume) linkedNode(ctx context.Context, ino core.Ino) (*node, error) {
	if n, ok := v.byIno[ino]; ok {
		return n, nil
	}
	if v.baseLinks == nil {
		v.baseLinks = map[core.Ino]*core.LinkedInode{}
		if !v.base.Links.Hash.IsZero() {
			lt, err := v.env.loadLinks(ctx, v.base.Links)
			if err != nil {
				v.baseLinks = nil
				return nil, err
			}
			for i := range lt.Inodes {
				v.baseLinks[lt.Inodes[i].Attr.Ino] = &lt.Inodes[i]
			}
		}
	}
	li, ok := v.baseLinks[ino]
	if !ok {
		return nil, fmt.Errorf("%w: linked inode %d missing from link table", core.ErrCorrupt, ino)
	}
	n := &node{attr: li.Attr, linked: true, content: li.Content}
	n.manifest = n.content.Manifest.Hash.IsZero()
	v.byIno[ino] = n
	return n, nil
}

// resolveContent loads a large file's manifest into content.Extents.
func (v *Volume) resolveContent(ctx context.Context, n *node) error {
	if n.manifest {
		return nil
	}
	xs, err := v.env.loadManifest(ctx, n.content.Manifest)
	if err != nil {
		return err
	}
	n.content.Extents = xs
	n.manifest = true
	return nil
}

// touch marks n modified and propagates the rebuild flag to its ancestors.
func (v *Volume) touch(n *node) {
	v.gen++
	n.gen = v.gen
	n.dirty = true
	v.changed = true
	if n.linked {
		v.linksDirty = true
		return
	}
	for p := n.parent; p != nil && !p.rebuild; p = p.parent {
		p.rebuild = true
		v.gen++
		p.gen = v.gen
	}
}

// touchDir marks a directory's entry set as modified.
func (v *Volume) touchDir(d *node) {
	d.rebuild = true
	v.touch(d)
}

func now() int64 { return time.Now().UnixNano() }

// Attr is the full attribute set reported to callers.
type Attr struct {
	core.Attr
	Nlink uint32
}

func (v *Volume) attrOf(n *node) Attr {
	a := Attr{Attr: n.attr}
	switch n.attr.Type {
	case core.TypeDir:
		a.Nlink = uint32(2 + n.nsub)
		if n.children == nil {
			// Unloaded directory: use the link count persisted in its
			// entry (trees written before it was persisted store 1).
			a.Nlink = max(n.attr.Nlink, 2)
		}
	case core.TypeReg:
		a.Nlink = max(n.attr.Nlink, 1)
		if n.parent == nil && !n.linked && n != v.root {
			a.Nlink = 0 // unlinked but still open
		}
		if n.linked {
			a.Nlink = n.attr.Nlink
		}
	default:
		a.Nlink = max(n.attr.Nlink, 1)
		if n.linked {
			a.Nlink = n.attr.Nlink
		}
	}
	return a
}
