package engine

import (
	"bytes"
	"context"
	"path"
	"sort"

	"agentfs/internal/core"
)

// ChangeKind classifies a difference between two versions.
type ChangeKind string

const (
	Added       ChangeKind = "added"
	Removed     ChangeKind = "removed"
	Modified    ChangeKind = "modified"     // content changed
	MetaChanged ChangeKind = "metadata"     // attributes only
	TypeChanged ChangeKind = "type_changed" // e.g. file -> symlink
	Renamed     ChangeKind = "renamed"      // same inode, new path
)

// Change is one difference.
type Change struct {
	Kind    ChangeKind    `json:"kind"`
	Path    string        `json:"path"`
	OldPath string        `json:"old_path,omitempty"`
	Type    core.FileType `json:"-"`
	TypeStr string        `json:"type"`
	Fields  []string      `json:"fields,omitempty"`
	OldSize uint64        `json:"old_size"`
	NewSize uint64        `json:"new_size"`
	Ino     core.Ino      `json:"ino"`
}

// DiffStats shows how much of the tree was actually examined.
type DiffStats struct {
	DirsCompared int `json:"dirs_compared"`
	DirsSkipped  int `json:"dirs_skipped_identical"`
	EntriesSeen  int `json:"entries_seen"`
}

// DiffOptions control Diff.
type DiffOptions struct {
	// Expand lists every entry inside added/removed directories rather
	// than reporting only the directory.
	Expand bool
	// IgnoreMtime suppresses changes that consist only of mtime/ctime.
	IgnoreMtime bool
}

type differ struct {
	env     *Env
	opts    DiffOptions
	la, lb  map[core.Ino]*core.LinkedInode
	changes []Change
	stats   DiffStats
}

// Diff compares two committed roots. Subtrees whose DirNode addresses are
// equal are skipped without being loaded, so the cost is proportional to
// the size of the change, not the size of the filesystem.
func (e *Env) Diff(ctx context.Context, a, b core.Hash, opts DiffOptions) ([]Change, DiffStats, error) {
	ra, err := e.LoadRoot(ctx, a)
	if err != nil {
		return nil, DiffStats{}, err
	}
	rb, err := e.LoadRoot(ctx, b)
	if err != nil {
		return nil, DiffStats{}, err
	}
	d := &differ{env: e, opts: opts}
	if d.la, err = e.linkMap(ctx, ra.Links); err != nil {
		return nil, DiffStats{}, err
	}
	if d.lb, err = e.linkMap(ctx, rb.Links); err != nil {
		return nil, DiffStats{}, err
	}
	if f := attrFields(&ra.RootAttr, &rb.RootAttr, true); len(f) > 0 {
		d.add(Change{Kind: MetaChanged, Path: "/", Type: core.TypeDir, Fields: f, Ino: core.RootIno})
	}
	if err := d.dir(ctx, "/", ra.Tree, rb.Tree); err != nil {
		return nil, DiffStats{}, err
	}
	d.detectRenames()
	sort.Slice(d.changes, func(i, j int) bool { return d.changes[i].Path < d.changes[j].Path })
	return d.changes, d.stats, nil
}

func (e *Env) linkMap(ctx context.Context, ref core.Ref) (map[core.Ino]*core.LinkedInode, error) {
	m := map[core.Ino]*core.LinkedInode{}
	if ref.Hash.IsZero() {
		return m, nil
	}
	lt, err := e.loadLinks(ctx, ref)
	if err != nil {
		return nil, err
	}
	for i := range lt.Inodes {
		m[lt.Inodes[i].Attr.Ino] = &lt.Inodes[i]
	}
	return m, nil
}

func (d *differ) add(c Change) {
	c.TypeStr = c.Type.String()
	d.changes = append(d.changes, c)
}

// resolve returns an entry's effective attrs and content (following the
// link table for multiply-linked inodes).
func resolveEntry(e *core.Entry, links map[core.Ino]*core.LinkedInode) (core.Attr, core.Content) {
	if e.Linked {
		if li, ok := links[e.Attr.Ino]; ok {
			return li.Attr, li.Content
		}
	}
	return e.Attr, e.Content
}

func (d *differ) dir(ctx context.Context, p string, a, b core.Ref) error {
	if a.Hash == b.Hash {
		d.stats.DirsSkipped++
		return nil
	}
	d.stats.DirsCompared++
	da, err := d.env.LoadDir(ctx, a)
	if err != nil {
		return err
	}
	db, err := d.env.LoadDir(ctx, b)
	if err != nil {
		return err
	}
	i, j := 0, 0
	for i < len(da.Entries) || j < len(db.Entries) {
		var ea, eb *core.Entry
		switch {
		case j >= len(db.Entries) || (i < len(da.Entries) && da.Entries[i].Name < db.Entries[j].Name):
			ea = &da.Entries[i]
			i++
		case i >= len(da.Entries) || db.Entries[j].Name < da.Entries[i].Name:
			eb = &db.Entries[j]
			j++
		default:
			ea, eb = &da.Entries[i], &db.Entries[j]
			i++
			j++
		}
		d.stats.EntriesSeen++
		name := ""
		if ea != nil {
			name = ea.Name
		} else {
			name = eb.Name
		}
		cp := path.Join(p, name)
		if err := d.entry(ctx, cp, ea, eb); err != nil {
			return err
		}
	}
	return nil
}

func (d *differ) entry(ctx context.Context, p string, ea, eb *core.Entry) error {
	switch {
	case eb == nil:
		aa, ca := resolveEntry(ea, d.la)
		d.add(Change{Kind: Removed, Path: p, Type: aa.Type, OldSize: aa.Size, Ino: aa.Ino})
		_ = ca
		if d.opts.Expand && aa.Type == core.TypeDir {
			return d.expand(ctx, p, ea.Subtree, Removed, d.la)
		}
		return nil
	case ea == nil:
		ab, _ := resolveEntry(eb, d.lb)
		d.add(Change{Kind: Added, Path: p, Type: ab.Type, NewSize: ab.Size, Ino: ab.Ino})
		if d.opts.Expand && ab.Type == core.TypeDir {
			return d.expand(ctx, p, eb.Subtree, Added, d.lb)
		}
		return nil
	}
	aa, ca := resolveEntry(ea, d.la)
	ab, cb := resolveEntry(eb, d.lb)
	if aa.Type != ab.Type {
		d.add(Change{Kind: TypeChanged, Path: p, Type: ab.Type, OldSize: aa.Size, NewSize: ab.Size, Ino: ab.Ino})
		return nil
	}
	if aa.Ino != ab.Ino {
		// Replaced by a different inode at the same path (e.g. atomic save
		// via rename): report as a modification of the path.
		d.add(Change{Kind: Modified, Path: p, Type: ab.Type, Fields: []string{"inode"}, OldSize: aa.Size, NewSize: ab.Size, Ino: ab.Ino})
		if aa.Type == core.TypeDir {
			return d.dir(ctx, p, ea.Subtree, eb.Subtree)
		}
		return nil
	}
	isDir := aa.Type == core.TypeDir
	fields := attrFields(&aa, &ab, isDir)
	if d.opts.IgnoreMtime {
		fields = without(fields, "mtime", "ctime", "atime")
	}
	switch aa.Type {
	case core.TypeDir:
		if len(fields) > 0 {
			d.add(Change{Kind: MetaChanged, Path: p, Type: ab.Type, Fields: fields, Ino: ab.Ino})
		}
		return d.dir(ctx, p, ea.Subtree, eb.Subtree)
	case core.TypeReg:
		if !sameContent(&ca, &cb) || aa.Size != ab.Size {
			d.add(Change{Kind: Modified, Path: p, Type: ab.Type, Fields: fields, OldSize: aa.Size, NewSize: ab.Size, Ino: ab.Ino})
			return nil
		}
	}
	if len(fields) > 0 {
		kind := MetaChanged
		if aa.Type == core.TypeSymlink && aa.Target != ab.Target {
			kind = Modified
		}
		d.add(Change{Kind: kind, Path: p, Type: ab.Type, Fields: fields, OldSize: aa.Size, NewSize: ab.Size, Ino: ab.Ino})
	}
	return nil
}

func (d *differ) expand(ctx context.Context, p string, ref core.Ref, kind ChangeKind, links map[core.Ino]*core.LinkedInode) error {
	dn, err := d.env.LoadDir(ctx, ref)
	if err != nil {
		return err
	}
	for i := range dn.Entries {
		e := &dn.Entries[i]
		a, _ := resolveEntry(e, links)
		cp := path.Join(p, e.Name)
		c := Change{Kind: kind, Path: cp, Type: a.Type, Ino: a.Ino}
		if kind == Added {
			c.NewSize = a.Size
		} else {
			c.OldSize = a.Size
		}
		d.add(c)
		if a.Type == core.TypeDir && !e.Linked {
			if err := d.expand(ctx, cp, e.Subtree, kind, links); err != nil {
				return err
			}
		}
	}
	return nil
}

// detectRenames pairs removed and added entries that share an inode
// number. Inode numbers are stable within a lineage, so this identifies
// renames exactly (no content heuristics).
func (d *differ) detectRenames() {
	removed := map[core.Ino]int{}
	for i, c := range d.changes {
		if c.Kind == Removed && c.Type != core.TypeDir || c.Kind == Removed && c.Type == core.TypeDir {
			removed[c.Ino] = i
		}
	}
	drop := map[int]bool{}
	for i := range d.changes {
		c := &d.changes[i]
		if c.Kind != Added {
			continue
		}
		if j, ok := removed[c.Ino]; ok && !drop[j] && d.changes[j].Type == c.Type {
			c.Kind = Renamed
			c.OldPath = d.changes[j].Path
			c.OldSize = d.changes[j].OldSize
			drop[j] = true
		}
	}
	if len(drop) == 0 {
		return
	}
	out := d.changes[:0]
	for i, c := range d.changes {
		if !drop[i] {
			out = append(out, c)
		}
	}
	d.changes = out
}

func sameContent(a, b *core.Content) bool {
	if !a.Manifest.Hash.IsZero() || !b.Manifest.Hash.IsZero() {
		return a.Manifest.Hash == b.Manifest.Hash
	}
	if !bytes.Equal(a.Inline, b.Inline) || len(a.Extents) != len(b.Extents) {
		return false
	}
	for i := range a.Extents {
		if a.Extents[i].Off != b.Extents[i].Off || a.Extents[i].Chunk.Hash != b.Extents[i].Chunk.Hash {
			return false
		}
	}
	return true
}

func attrFields(a, b *core.Attr, dir bool) []string {
	var f []string
	if a.Mode != b.Mode {
		f = append(f, "mode")
	}
	if a.Uid != b.Uid {
		f = append(f, "uid")
	}
	if a.Gid != b.Gid {
		f = append(f, "gid")
	}
	if a.Target != b.Target {
		f = append(f, "target")
	}
	if !dir && a.Mtime != b.Mtime {
		f = append(f, "mtime")
	}
	if a.Atime != b.Atime {
		f = append(f, "atime")
	}
	if a.Rdev != b.Rdev {
		f = append(f, "rdev")
	}
	if len(a.Xattrs) != len(b.Xattrs) {
		f = append(f, "xattrs")
	} else {
		for i := range a.Xattrs {
			if a.Xattrs[i].Name != b.Xattrs[i].Name || !bytes.Equal(a.Xattrs[i].Value, b.Xattrs[i].Value) {
				f = append(f, "xattrs")
				break
			}
		}
	}
	return f
}

func without(fs []string, drop ...string) []string {
	out := fs[:0]
	for _, f := range fs {
		keep := true
		for _, d := range drop {
			if f == d {
				keep = false
			}
		}
		if keep {
			out = append(out, f)
		}
	}
	return out
}

// Conflict is a path changed incompatibly on both sides of a merge.
type Conflict struct {
	Path   string     `json:"path"`
	Ours   ChangeKind `json:"ours"`
	Theirs ChangeKind `json:"theirs"`
}

// Conflicts performs three-way conflict detection: a path conflicts when
// both ours and theirs changed it relative to base and the two results
// differ. It does not merge content; it gives higher layers (Git-style or
// application-specific merges) the information they need.
func (e *Env) Conflicts(ctx context.Context, base, ours, theirs core.Hash) ([]Conflict, error) {
	co, _, err := e.Diff(ctx, base, ours, DiffOptions{Expand: true, IgnoreMtime: true})
	if err != nil {
		return nil, err
	}
	ct, _, err := e.Diff(ctx, base, theirs, DiffOptions{Expand: true, IgnoreMtime: true})
	if err != nil {
		return nil, err
	}
	om := map[string]ChangeKind{}
	for _, c := range co {
		om[c.Path] = c.Kind
		if c.OldPath != "" {
			om[c.OldPath] = c.Kind
		}
	}
	var out []Conflict
	seen := map[string]bool{}
	var final []Change
	if len(ct) > 0 {
		// Determine whether ours and theirs ended up identical per path.
		final, _, err = e.Diff(ctx, ours, theirs, DiffOptions{Expand: true, IgnoreMtime: true})
		if err != nil {
			return nil, err
		}
	}
	differs := map[string]bool{}
	for _, c := range final {
		differs[c.Path] = true
		if c.OldPath != "" {
			differs[c.OldPath] = true
		}
	}
	for _, c := range ct {
		for _, p := range []string{c.Path, c.OldPath} {
			if p == "" || seen[p] {
				continue
			}
			if ok, has := om[p]; has && differs[p] {
				out = append(out, Conflict{Path: p, Ours: ok, Theirs: c.Kind})
				seen[p] = true
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}
