package engine

import (
	"context"
	"sort"
	"syscall"

	"agentfs/internal/core"
)

// DirEntry is one entry returned by Readdir.
type DirEntry struct {
	Name string
	Ino  core.Ino
	Type core.FileType
}

// ensureLoaded makes sure directory ino is materialised, fetching its
// DirNode (and the link table if needed) without holding the volume lock.
func (v *Volume) ensureLoaded(ctx context.Context, ino core.Ino) error {
	for attempt := 0; attempt < 8; attempt++ {
		v.mu.RLock()
		n, ok := v.byIno[ino]
		if !ok {
			v.mu.RUnlock()
			return syscall.ESTALE
		}
		if n.attr.Type != core.TypeDir {
			v.mu.RUnlock()
			return syscall.ENOTDIR
		}
		if n.children != nil {
			v.mu.RUnlock()
			return nil
		}
		base := n.base
		needLinks := v.baseLinks == nil && !v.base.Links.Hash.IsZero()
		linksRef := v.base.Links
		v.mu.RUnlock()

		// Network I/O outside the lock; results land in shared caches.
		if !base.Hash.IsZero() {
			d, err := v.env.LoadDir(ctx, base)
			if err != nil {
				return err
			}
			if needLinks {
				for i := range d.Entries {
					if d.Entries[i].Linked {
						if _, err := v.env.loadLinks(ctx, linksRef); err != nil {
							return err
						}
						break
					}
				}
			}
		}
		v.mu.Lock()
		if n.children == nil && n.base == base {
			err := v.loadDir(ctx, n) // served from cache
			v.mu.Unlock()
			return err
		}
		v.mu.Unlock()
	}
	return syscall.EAGAIN
}

// ensureContent resolves a file's manifest outside the lock.
func (v *Volume) ensureContent(ctx context.Context, ino core.Ino) error {
	v.mu.RLock()
	n, ok := v.byIno[ino]
	if !ok {
		v.mu.RUnlock()
		return syscall.ESTALE
	}
	if n.manifest || n.attr.Type != core.TypeReg {
		v.mu.RUnlock()
		return nil
	}
	ref := n.content.Manifest
	v.mu.RUnlock()
	if _, err := v.env.loadManifest(ctx, ref); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if !n.manifest && n.content.Manifest == ref {
		return v.resolveContent(ctx, n)
	}
	return nil
}

// Getattr returns an inode's attributes.
func (v *Volume) Getattr(ctx context.Context, ino core.Ino) (Attr, error) {
	v.mu.RLock()
	n, ok := v.byIno[ino]
	if ok && (n.attr.Type != core.TypeDir || n.children != nil) {
		a := v.attrOf(n)
		v.mu.RUnlock()
		return a, nil
	}
	v.mu.RUnlock()
	if !ok {
		return Attr{}, syscall.ESTALE
	}
	// Directories are loaded so nlink is exact.
	if err := v.ensureLoaded(ctx, ino); err != nil {
		return Attr{}, err
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.attrOf(n), nil
}

// Lookup resolves name in directory parent.
func (v *Volume) Lookup(ctx context.Context, parent core.Ino, name string) (Attr, error) {
	if len(name) > core.MaxNameLen {
		return Attr{}, syscall.ENAMETOOLONG
	}
	if err := v.ensureLoaded(ctx, parent); err != nil {
		return Attr{}, err
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	p := v.byIno[parent]
	if p == nil || p.children == nil {
		return Attr{}, syscall.ESTALE
	}
	c, ok := p.children[name]
	if !ok {
		return Attr{}, syscall.ENOENT
	}
	return v.attrOf(c), nil
}

// Readdir lists a directory sorted by name.
func (v *Volume) Readdir(ctx context.Context, ino core.Ino) ([]DirEntry, error) {
	if err := v.ensureLoaded(ctx, ino); err != nil {
		return nil, err
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	n := v.byIno[ino]
	if n == nil || n.children == nil {
		return nil, syscall.ESTALE
	}
	out := make([]DirEntry, 0, len(n.children))
	for name, c := range n.children {
		out = append(out, DirEntry{Name: name, Ino: c.attr.Ino, Type: c.attr.Type})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// lockDir loads and write-locks for a mutation of directory parent.
func (v *Volume) lockDir(ctx context.Context, parent core.Ino) (*node, error) {
	if v.readOnly {
		return nil, ErrReadOnly
	}
	if err := v.ensureLoaded(ctx, parent); err != nil {
		return nil, err
	}
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil, ErrClosed
	}
	p := v.byIno[parent]
	if p == nil || p.children == nil {
		v.mu.Unlock()
		return nil, syscall.ESTALE
	}
	if p.parent == nil && p != v.root {
		v.mu.Unlock()
		return nil, syscall.ENOENT // directory was removed
	}
	return p, nil
}

// NewInode describes an inode to create.
type NewInode struct {
	Type   core.FileType
	Mode   uint32
	Uid    uint32
	Gid    uint32
	Rdev   uint32
	Target string
}

// Create makes a new inode named name in parent. If exclusive is false and
// a regular file already exists, it is returned instead (O_CREAT without
// O_EXCL).
func (v *Volume) Create(ctx context.Context, parent core.Ino, name string, ni NewInode, exclusive bool) (Attr, bool, error) {
	if err := core.ValidateName(name); err != nil {
		if len(name) > core.MaxNameLen {
			return Attr{}, false, syscall.ENAMETOOLONG
		}
		return Attr{}, false, syscall.EINVAL
	}
	if len(ni.Target) > core.MaxTargetLen {
		return Attr{}, false, syscall.ENAMETOOLONG
	}
	p, err := v.lockDir(ctx, parent)
	if err != nil {
		return Attr{}, false, err
	}
	defer v.mu.Unlock()
	if c, ok := p.children[name]; ok {
		if exclusive || ni.Type != core.TypeReg {
			return Attr{}, false, syscall.EEXIST
		}
		if c.attr.Type == core.TypeDir {
			return Attr{}, false, syscall.EISDIR
		}
		return v.attrOf(c), false, nil
	}
	t := now()
	n := &node{
		attr: core.Attr{
			Ino: v.nextIno, Type: ni.Type, Mode: ni.Mode & 0o7777, Uid: ni.Uid, Gid: ni.Gid,
			Nlink: 1, Mtime: t, Ctime: t, Rdev: ni.Rdev, Target: ni.Target,
		},
		parent:   p,
		name:     name,
		manifest: true,
	}
	v.nextIno++
	switch ni.Type {
	case core.TypeDir:
		n.children = map[string]*node{}
		n.rebuild = true
		p.nsub++
		v.stats.Dirs++
	case core.TypeSymlink:
		n.attr.Size = uint64(len(ni.Target))
		v.stats.Symlinks++
	case core.TypeReg:
		v.stats.Files++
	}
	v.byIno[n.attr.Ino] = n
	p.children[name] = n
	p.attr.Mtime, p.attr.Ctime = t, t
	v.touchDir(p)
	v.touch(n)
	v.notify(p, name, EventCreate)
	return v.attrOf(n), true, nil
}

// Readlink returns a symlink's target.
func (v *Volume) Readlink(ctx context.Context, ino core.Ino) (string, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	n, err := v.node(ino)
	if err != nil {
		return "", err
	}
	if n.attr.Type != core.TypeSymlink {
		return "", syscall.EINVAL
	}
	return n.attr.Target, nil
}

// Link creates a hard link to ino named newName in newParent.
func (v *Volume) Link(ctx context.Context, ino, newParent core.Ino, newName string) (Attr, error) {
	if err := core.ValidateName(newName); err != nil {
		return Attr{}, syscall.EINVAL
	}
	p, err := v.lockDir(ctx, newParent)
	if err != nil {
		return Attr{}, err
	}
	defer v.mu.Unlock()
	n, err := v.node(ino)
	if err != nil {
		return Attr{}, err
	}
	if n.attr.Type == core.TypeDir {
		return Attr{}, syscall.EPERM
	}
	if _, ok := p.children[newName]; ok {
		return Attr{}, syscall.EEXIST
	}
	if n.parent == nil && !n.linked {
		return Attr{}, syscall.ENOENT // unlinked file
	}
	if !n.linked {
		// Move the inode into the link table; its old directory entry
		// becomes a reference.
		old := n.parent
		v.touchDir(old)
		n.linked = true
		n.parent = nil
		n.attr.Nlink = 1
	}
	n.attr.Nlink++
	n.attr.Ctime = now()
	p.children[newName] = n
	p.attr.Mtime, p.attr.Ctime = n.attr.Ctime, n.attr.Ctime
	v.touchDir(p)
	v.touch(n)
	v.notify(p, newName, EventCreate)
	return v.attrOf(n), nil
}

// dropLink decrements an inode's link count after a directory entry was
// removed, releasing it when no links or open handles remain.
func (v *Volume) dropLink(n *node) {
	t := now()
	n.attr.Ctime = t
	if n.linked {
		n.attr.Nlink--
		v.touch(n)
		if n.attr.Nlink > 0 {
			return
		}
	} else {
		n.parent = nil
		n.attr.Nlink = 0
	}
	switch n.attr.Type {
	case core.TypeReg:
		v.stats.Files--
		v.stats.LogicalBytes -= n.attr.Size
	case core.TypeSymlink:
		v.stats.Symlinks--
	case core.TypeDir:
		v.stats.Dirs--
	}
	if n.open == 0 {
		v.forget(n)
	}
}

func (v *Volume) forget(n *node) {
	if n.data != nil {
		n.data.close()
		n.data = nil
	}
	delete(v.dirtyFiles, n)
	if cur, ok := v.byIno[n.attr.Ino]; ok && cur == n {
		delete(v.byIno, n.attr.Ino)
	}
}

// Unlink removes a non-directory entry.
func (v *Volume) Unlink(ctx context.Context, parent core.Ino, name string) error {
	p, err := v.lockDir(ctx, parent)
	if err != nil {
		return err
	}
	defer v.mu.Unlock()
	c, ok := p.children[name]
	if !ok {
		return syscall.ENOENT
	}
	if c.attr.Type == core.TypeDir {
		return syscall.EISDIR
	}
	delete(p.children, name)
	p.attr.Mtime, p.attr.Ctime = now(), now()
	v.touchDir(p)
	v.dropLink(c)
	v.notify(p, name, EventRemove)
	return nil
}

// Rmdir removes an empty directory.
func (v *Volume) Rmdir(ctx context.Context, parent core.Ino, name string) error {
	// Load the child first so emptiness can be checked.
	if a, err := v.Lookup(ctx, parent, name); err == nil && a.Type == core.TypeDir {
		if err := v.ensureLoaded(ctx, a.Ino); err != nil {
			return err
		}
	}
	p, err := v.lockDir(ctx, parent)
	if err != nil {
		return err
	}
	defer v.mu.Unlock()
	c, ok := p.children[name]
	if !ok {
		return syscall.ENOENT
	}
	if c.attr.Type != core.TypeDir {
		return syscall.ENOTDIR
	}
	if c.children == nil {
		return syscall.EAGAIN
	}
	if len(c.children) > 0 {
		return syscall.ENOTEMPTY
	}
	delete(p.children, name)
	p.nsub--
	p.attr.Mtime, p.attr.Ctime = now(), now()
	v.touchDir(p)
	v.dropLink(c)
	v.notify(p, name, EventRemove)
	return nil
}

// Rename flags (linux/fs.h).
const (
	RenameNoReplace = 1 << 0
	RenameExchange  = 1 << 1
)

// Rename atomically moves oldName in oldParent to newName in newParent,
// replacing any existing compatible target.
func (v *Volume) Rename(ctx context.Context, oldParent core.Ino, oldName string, newParent core.Ino, newName string, flags uint32) error {
	if v.readOnly {
		return ErrReadOnly
	}
	if err := core.ValidateName(newName); err != nil {
		return syscall.EINVAL
	}
	if flags&^(RenameNoReplace|RenameExchange) != 0 {
		return syscall.EINVAL
	}
	if err := v.ensureLoaded(ctx, oldParent); err != nil {
		return err
	}
	if err := v.ensureLoaded(ctx, newParent); err != nil {
		return err
	}
	// A replaced directory target must be loaded to check emptiness.
	if a, err := v.Lookup(ctx, newParent, newName); err == nil && a.Type == core.TypeDir {
		if err := v.ensureLoaded(ctx, a.Ino); err != nil {
			return err
		}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	op, np := v.byIno[oldParent], v.byIno[newParent]
	if op == nil || np == nil || op.children == nil || np.children == nil {
		return syscall.ESTALE
	}
	src, ok := op.children[oldName]
	if !ok {
		return syscall.ENOENT
	}
	dst, exists := np.children[newName]
	if src == dst {
		return nil // same inode: POSIX says do nothing
	}
	// A directory may not be moved beneath itself.
	if src.attr.Type == core.TypeDir {
		for a := np; a != nil; a = a.parent {
			if a == src {
				return syscall.EINVAL
			}
		}
	}
	if flags&RenameExchange != 0 {
		if !exists {
			return syscall.ENOENT
		}
		if dst.attr.Type == core.TypeDir {
			for a := op; a != nil; a = a.parent {
				if a == dst {
					return syscall.EINVAL
				}
			}
		}
		op.children[oldName], np.children[newName] = dst, src
		if src.attr.Type == core.TypeDir {
			op.nsub--
			np.nsub++
		}
		if dst.attr.Type == core.TypeDir {
			np.nsub--
			op.nsub++
		}
		v.reparent(src, np, newName)
		v.reparent(dst, op, oldName)
		v.finishRename(op, np)
		v.notify(op, oldName, EventRename)
		v.notify(np, newName, EventRename)
		return nil
	}
	if exists {
		if flags&RenameNoReplace != 0 {
			return syscall.EEXIST
		}
		if src.attr.Type == core.TypeDir {
			if dst.attr.Type != core.TypeDir {
				return syscall.ENOTDIR
			}
			if dst.children == nil {
				return syscall.EAGAIN
			}
			if len(dst.children) > 0 {
				return syscall.ENOTEMPTY
			}
		} else if dst.attr.Type == core.TypeDir {
			return syscall.EISDIR
		}
	}
	delete(op.children, oldName)
	if exists {
		delete(np.children, newName)
		if dst.attr.Type == core.TypeDir {
			np.nsub--
		}
		v.dropLink(dst)
	}
	np.children[newName] = src
	if src.attr.Type == core.TypeDir {
		op.nsub--
		np.nsub++
	}
	v.reparent(src, np, newName)
	v.finishRename(op, np)
	v.notify(op, oldName, EventRename)
	v.notify(np, newName, EventCreate)
	return nil
}

func (v *Volume) reparent(n, parent *node, name string) {
	n.attr.Ctime = now()
	if !n.linked {
		n.parent = parent
		n.name = name
	}
	v.touch(n)
}

func (v *Volume) finishRename(op, np *node) {
	t := now()
	op.attr.Mtime, op.attr.Ctime = t, t
	np.attr.Mtime, np.attr.Ctime = t, t
	v.touchDir(op)
	if np != op {
		v.touchDir(np)
	}
}

// SetAttr carries optional attribute updates.
type SetAttr struct {
	Mode  *uint32
	Uid   *uint32
	Gid   *uint32
	Size  *uint64
	Mtime *int64
	Atime *int64 // accepted and ignored: agentfs does not persist atime
}

// Setattr updates attributes (chmod, chown, truncate, utimes).
func (v *Volume) Setattr(ctx context.Context, ino core.Ino, s SetAttr) (Attr, error) {
	if v.readOnly {
		return Attr{}, ErrReadOnly
	}
	if s.Size != nil {
		if err := v.ensureContent(ctx, ino); err != nil {
			return Attr{}, err
		}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	n, err := v.node(ino)
	if err != nil {
		return Attr{}, err
	}
	changed := false
	if s.Mode != nil {
		n.attr.Mode = *s.Mode & 0o7777
		changed = true
	}
	if s.Uid != nil {
		n.attr.Uid = *s.Uid
		changed = true
	}
	if s.Gid != nil {
		n.attr.Gid = *s.Gid
		changed = true
	}
	if s.Size != nil {
		if n.attr.Type == core.TypeDir {
			return Attr{}, syscall.EISDIR
		}
		if n.attr.Type != core.TypeReg {
			return Attr{}, syscall.EINVAL
		}
		if err := v.truncate(n, *s.Size); err != nil {
			return Attr{}, err
		}
		changed = true
	}
	if s.Mtime != nil {
		n.attr.Mtime = *s.Mtime
		changed = true
	}
	if changed {
		n.attr.Ctime = now()
		v.touch(n)
	} else if s.Atime != nil {
		// atime-only updates are accepted without dirtying the inode.
	}
	return v.attrOf(n), nil
}

// Xattr operations.

func (v *Volume) GetXattr(ctx context.Context, ino core.Ino, name string) ([]byte, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	n, err := v.node(ino)
	if err != nil {
		return nil, err
	}
	for _, x := range n.attr.Xattrs {
		if x.Name == name {
			return x.Value, nil
		}
	}
	return nil, syscall.ENODATA
}

func (v *Volume) ListXattr(ctx context.Context, ino core.Ino) ([]string, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	n, err := v.node(ino)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(n.attr.Xattrs))
	for i, x := range n.attr.Xattrs {
		out[i] = x.Name
	}
	return out, nil
}

// Xattr set flags.
const (
	XattrCreate  = 1
	XattrReplace = 2
)

func (v *Volume) SetXattr(ctx context.Context, ino core.Ino, name string, value []byte, flags uint32) error {
	if v.readOnly {
		return ErrReadOnly
	}
	if name == "" || len(name) > core.MaxNameLen {
		return syscall.ERANGE
	}
	if len(value) > core.MaxXattrValue {
		return syscall.E2BIG
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	n, err := v.node(ino)
	if err != nil {
		return err
	}
	i := sort.Search(len(n.attr.Xattrs), func(i int) bool { return n.attr.Xattrs[i].Name >= name })
	found := i < len(n.attr.Xattrs) && n.attr.Xattrs[i].Name == name
	switch {
	case found && flags&XattrCreate != 0:
		return syscall.EEXIST
	case !found && flags&XattrReplace != 0:
		return syscall.ENODATA
	}
	val := append([]byte(nil), value...)
	if found {
		n.attr.Xattrs[i].Value = val
	} else {
		if len(n.attr.Xattrs) >= core.MaxXattrs {
			return syscall.ENOSPC
		}
		n.attr.Xattrs = append(n.attr.Xattrs, core.Xattr{})
		copy(n.attr.Xattrs[i+1:], n.attr.Xattrs[i:])
		n.attr.Xattrs[i] = core.Xattr{Name: name, Value: val}
	}
	n.attr.Ctime = now()
	v.touch(n)
	return nil
}

func (v *Volume) RemoveXattr(ctx context.Context, ino core.Ino, name string) error {
	if v.readOnly {
		return ErrReadOnly
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	n, err := v.node(ino)
	if err != nil {
		return err
	}
	for i, x := range n.attr.Xattrs {
		if x.Name == name {
			n.attr.Xattrs = append(n.attr.Xattrs[:i:i], n.attr.Xattrs[i+1:]...)
			n.attr.Ctime = now()
			v.touch(n)
			return nil
		}
	}
	return syscall.ENODATA
}
