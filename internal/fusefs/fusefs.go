// Package fusefs exposes an engine.Volume as a FUSE filesystem.
package fusefs

import (
	"context"
	"errors"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/internal/obs"
)

// Options configure a mount.
type Options struct {
	ReadOnly bool
	// Barrier is called on fsync/fdatasync/syncfs (durable mode). If nil,
	// fsync does not provide remote durability (checkpointed mode).
	Barrier func(ctx context.Context) error
	// Cache TTLs for kernel entry/attribute caches. Safe to make long
	// because a mount is the branch's only writer (or read-only).
	EntryTTL time.Duration
	AttrTTL  time.Duration
	Debug    bool
	FsName   string
	// AllowOther lets other users access the mount (requires
	// user_allow_other in /etc/fuse.conf when not root).
	AllowOther bool
}

// FS is the root of a mounted volume.
type FS struct {
	vol  *engine.Volume
	opts Options
}

type node struct {
	fs.Inode
	fsys *FS
	ino  core.Ino
}

var (
	_ fs.NodeLookuper       = (*node)(nil)
	_ fs.NodeGetattrer      = (*node)(nil)
	_ fs.NodeSetattrer      = (*node)(nil)
	_ fs.NodeReaddirer      = (*node)(nil)
	_ fs.NodeMkdirer        = (*node)(nil)
	_ fs.NodeCreater        = (*node)(nil)
	_ fs.NodeMknoder        = (*node)(nil)
	_ fs.NodeSymlinker      = (*node)(nil)
	_ fs.NodeReadlinker     = (*node)(nil)
	_ fs.NodeLinker         = (*node)(nil)
	_ fs.NodeUnlinker       = (*node)(nil)
	_ fs.NodeRmdirer        = (*node)(nil)
	_ fs.NodeRenamer        = (*node)(nil)
	_ fs.NodeOpener         = (*node)(nil)
	_ fs.NodeFsyncer        = (*node)(nil)
	_ fs.NodeStatfser       = (*node)(nil)
	_ fs.NodeGetxattrer     = (*node)(nil)
	_ fs.NodeSetxattrer     = (*node)(nil)
	_ fs.NodeListxattrer    = (*node)(nil)
	_ fs.NodeRemovexattrer  = (*node)(nil)
	_ fs.NodeOpendirHandler = (*node)(nil)
	_ fs.NodeOnForgetter    = (*node)(nil)
)

func errno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var e syscall.Errno
	if errors.As(err, &e) {
		return e
	}
	if errors.Is(err, context.Canceled) {
		return syscall.EINTR
	}
	return syscall.EIO
}

func track(op string, start time.Time, err error) syscall.Errno {
	obs.FSOpLatency.Observe(context.Background(), op, time.Since(start))
	e := errno(err)
	if e != 0 && e != syscall.ENOENT && e != syscall.ENODATA {
		obs.FSOpErrors.Add(context.Background(), op, 1)
	}
	return e
}

func typeMode(t core.FileType) uint32 {
	switch t {
	case core.TypeDir:
		return syscall.S_IFDIR
	case core.TypeSymlink:
		return syscall.S_IFLNK
	case core.TypeFifo:
		return syscall.S_IFIFO
	case core.TypeSock:
		return syscall.S_IFSOCK
	case core.TypeChar:
		return syscall.S_IFCHR
	case core.TypeBlock:
		return syscall.S_IFBLK
	}
	return syscall.S_IFREG
}

func fileType(mode uint32) core.FileType {
	switch mode & syscall.S_IFMT {
	case syscall.S_IFDIR:
		return core.TypeDir
	case syscall.S_IFLNK:
		return core.TypeSymlink
	case syscall.S_IFIFO:
		return core.TypeFifo
	case syscall.S_IFSOCK:
		return core.TypeSock
	case syscall.S_IFCHR:
		return core.TypeChar
	case syscall.S_IFBLK:
		return core.TypeBlock
	}
	return core.TypeReg
}

func fill(a engine.Attr, out *fuse.Attr) {
	out.Ino = uint64(a.Ino)
	out.Size = a.Size
	out.Blocks = (a.Size + 511) / 512
	out.Blksize = 4096
	out.Mode = typeMode(a.Type) | (a.Mode & 0o7777)
	out.Nlink = a.Nlink
	out.Owner = fuse.Owner{Uid: a.Uid, Gid: a.Gid}
	out.Rdev = a.Rdev
	ms, mn := uint64(a.Mtime/1e9), uint32(a.Mtime%1e9)
	cs, cn := uint64(a.Ctime/1e9), uint32(a.Ctime%1e9)
	out.Mtime, out.Mtimensec = ms, mn
	out.Atime, out.Atimensec = ms, mn
	if a.Atime != 0 {
		out.Atime, out.Atimensec = uint64(a.Atime/1e9), uint32(a.Atime%1e9)
	}
	out.Ctime, out.Ctimensec = cs, cn
}

func caller(ctx context.Context) (uint32, uint32) {
	if c, ok := fuse.FromContext(ctx); ok {
		return c.Uid, c.Gid
	}
	return 0, 0
}

// NewRoot returns the root inode for fs.Mount.
func NewRoot(v *engine.Volume, o Options) (fs.InodeEmbedder, *fs.Options) {
	if o.EntryTTL == 0 {
		o.EntryTTL = 30 * time.Second
	}
	if o.AttrTTL == 0 {
		o.AttrTTL = 30 * time.Second
	}
	f := &FS{vol: v, opts: o}
	root := &node{fsys: f, ino: core.RootIno}
	neg := o.EntryTTL
	mopts := []string{"default_permissions"}
	if o.ReadOnly {
		mopts = append(mopts, "ro")
	}
	name := o.FsName
	if name == "" {
		name = "agentfs"
	}
	return root, &fs.Options{
		EntryTimeout:    &o.EntryTTL,
		AttrTimeout:     &o.AttrTTL,
		NegativeTimeout: &neg,
		NullPermissions: true, // mode 0000 files are legal
		RootStableAttr:  &fs.StableAttr{Ino: uint64(core.RootIno)},
		MountOptions: fuse.MountOptions{
			FsName:        name,
			Name:          "agentfs",
			Options:       mopts,
			MaxWrite:      1 << 20,
			MaxReadAhead:  1 << 20,
			MaxBackground: 64,
			AllowOther:    o.AllowOther,
			Debug:         o.Debug,
		},
	}
}

func (n *node) child(ctx context.Context, a engine.Attr, out *fuse.EntryOut) *fs.Inode {
	fill(a, &out.Attr)
	out.Ino = uint64(a.Ino)
	c := &node{fsys: n.fsys, ino: a.Ino}
	in := n.NewInode(ctx, c, fs.StableAttr{Mode: typeMode(a.Type), Ino: uint64(a.Ino)})
	if in.Operations() == fs.InodeEmbedder(c) {
		// A new kernel-visible inode: keep the engine inode alive until
		// the kernel forgets it (OnForget).
		n.fsys.vol.Hold(a.Ino)
	}
	return in
}

// OnForget is called when the kernel drops its last reference to the inode.
func (n *node) OnForget() { n.fsys.vol.Unhold(n.ino) }

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	t := time.Now()
	a, err := n.fsys.vol.Lookup(ctx, n.ino, name)
	if e := track("lookup", t, err); e != 0 {
		return nil, e
	}
	return n.child(ctx, a, out), 0
}

func (n *node) Getattr(ctx context.Context, f fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	t := time.Now()
	a, err := n.fsys.vol.Getattr(ctx, n.ino)
	if e := track("getattr", t, err); e != 0 {
		return e
	}
	fill(a, &out.Attr)
	return 0
}

func (n *node) Setattr(ctx context.Context, f fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	t := time.Now()
	var s engine.SetAttr
	if m, ok := in.GetMode(); ok {
		s.Mode = &m
	}
	if u, ok := in.GetUID(); ok {
		s.Uid = &u
	}
	if g, ok := in.GetGID(); ok {
		s.Gid = &g
	}
	if sz, ok := in.GetSize(); ok {
		s.Size = &sz
	}
	if mt, ok := in.GetMTime(); ok {
		v := mt.UnixNano()
		s.Mtime = &v
	}
	if at, ok := in.GetATime(); ok {
		v := at.UnixNano()
		s.Atime = &v
	}
	a, err := n.fsys.vol.Setattr(ctx, n.ino, s)
	if e := track("setattr", t, err); e != 0 {
		return e
	}
	fill(a, &out.Attr)
	return 0
}

func (n *node) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	t := time.Now()
	ents, err := n.fsys.vol.Readdir(ctx, n.ino)
	if e := track("readdir", t, err); e != 0 {
		return nil, e
	}
	out := make([]fuse.DirEntry, 0, len(ents)+2)
	parent := uint64(n.ino)
	if _, p := n.Parent(); p != nil {
		parent = p.StableAttr().Ino
	}
	out = append(out, fuse.DirEntry{Name: ".", Ino: uint64(n.ino), Mode: syscall.S_IFDIR},
		fuse.DirEntry{Name: "..", Ino: parent, Mode: syscall.S_IFDIR})
	for _, e := range ents {
		out = append(out, fuse.DirEntry{Name: e.Name, Ino: uint64(e.Ino), Mode: typeMode(e.Type)})
	}
	return fs.NewListDirStream(out), 0
}

// OpendirHandle lets the kernel cache directory listings
// (FOPEN_CACHE_DIR). This is safe because a mount is the branch's only
// writer (or immutable): the kernel drops a cached listing whenever the
// directory is modified through this mount, and nobody else modifies it.
func (n *node) OpendirHandle(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	return &dirHandle{n: n}, fuse.FOPEN_CACHE_DIR | fuse.FOPEN_KEEP_CACHE, 0
}

type dirHandle struct {
	n  *node
	ds fs.DirStream
}

var (
	_ fs.FileReaddirenter = (*dirHandle)(nil)
	_ fs.FileSeekdirer    = (*dirHandle)(nil)
	_ fs.FileReleasedirer = (*dirHandle)(nil)
)

func (d *dirHandle) open(ctx context.Context) syscall.Errno {
	if d.ds != nil {
		return 0
	}
	var e syscall.Errno
	d.ds, e = d.n.Readdir(ctx)
	return e
}

func (d *dirHandle) Readdirent(ctx context.Context) (*fuse.DirEntry, syscall.Errno) {
	if e := d.open(ctx); e != 0 {
		return nil, e
	}
	if !d.ds.HasNext() {
		return nil, 0
	}
	ent, e := d.ds.Next()
	return &ent, e
}

func (d *dirHandle) Seekdir(ctx context.Context, off uint64) syscall.Errno {
	if e := d.open(ctx); e != 0 {
		return e
	}
	if sd, ok := d.ds.(fs.FileSeekdirer); ok {
		return sd.Seekdir(ctx, off)
	}
	return syscall.ENOTSUP
}

func (d *dirHandle) Releasedir(ctx context.Context, flags uint32) {
	if d.ds != nil {
		d.ds.Close()
	}
}

func (n *node) create(ctx context.Context, op, name string, ni engine.NewInode, excl bool, out *fuse.EntryOut) (*fs.Inode, engine.Attr, syscall.Errno) {
	t := time.Now()
	ni.Uid, ni.Gid = caller(ctx)
	a, _, err := n.fsys.vol.Create(ctx, n.ino, name, ni, excl)
	if e := track(op, t, err); e != 0 {
		return nil, a, e
	}
	return n.child(ctx, a, out), a, 0
}

func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	in, _, e := n.create(ctx, "mkdir", name, engine.NewInode{Type: core.TypeDir, Mode: mode}, true, out)
	return in, e
}

func (n *node) Mknod(ctx context.Context, name string, mode, dev uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	in, _, e := n.create(ctx, "mknod", name, engine.NewInode{Type: fileType(mode), Mode: mode, Rdev: dev}, true, out)
	return in, e
}

func (n *node) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	in, _, e := n.create(ctx, "symlink", name, engine.NewInode{Type: core.TypeSymlink, Mode: 0o777, Target: target}, true, out)
	return in, e
}

func (n *node) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	in, a, e := n.create(ctx, "create", name, engine.NewInode{Type: core.TypeReg, Mode: mode}, flags&syscall.O_EXCL != 0, out)
	if e != 0 {
		return nil, nil, 0, e
	}
	if _, err := n.fsys.vol.Open(ctx, a.Ino); err != nil {
		return nil, nil, 0, errno(err)
	}
	if flags&syscall.O_TRUNC != 0 && a.Size > 0 {
		zero := uint64(0)
		if _, err := n.fsys.vol.Setattr(ctx, a.Ino, engine.SetAttr{Size: &zero}); err != nil {
			return nil, nil, 0, errno(err)
		}
	}
	return in, &handle{fsys: n.fsys, ino: a.Ino}, n.fsys.openFlags(), 0
}

func (n *node) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	t := time.Now()
	s, err := n.fsys.vol.Readlink(ctx, n.ino)
	if e := track("readlink", t, err); e != 0 {
		return nil, e
	}
	return []byte(s), 0
}

func (n *node) Link(ctx context.Context, target fs.InodeEmbedder, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	t := time.Now()
	tn, ok := target.(*node)
	if !ok {
		return nil, syscall.EXDEV
	}
	a, err := n.fsys.vol.Link(ctx, tn.ino, n.ino, name)
	if e := track("link", t, err); e != 0 {
		return nil, e
	}
	return n.child(ctx, a, out), 0
}

func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	t := time.Now()
	return track("unlink", t, n.fsys.vol.Unlink(ctx, n.ino, name))
}

func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	t := time.Now()
	return track("rmdir", t, n.fsys.vol.Rmdir(ctx, n.ino, name))
}

func (n *node) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	t := time.Now()
	np, ok := newParent.(*node)
	if !ok {
		return syscall.EXDEV
	}
	return track("rename", t, n.fsys.vol.Rename(ctx, n.ino, name, np.ino, newName, flags))
}

func (f *FS) openFlags() uint32 {
	// The page cache stays coherent because this mount is the only writer
	// (or the view is immutable), so cached data survives open/close.
	return fuse.FOPEN_KEEP_CACHE
}

func (n *node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	t := time.Now()
	if n.fsys.opts.ReadOnly && flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_TRUNC) != 0 {
		return nil, 0, syscall.EROFS
	}
	_, err := n.fsys.vol.Open(ctx, n.ino)
	if e := track("open", t, err); e != 0 {
		return nil, 0, e
	}
	if flags&syscall.O_TRUNC != 0 {
		zero := uint64(0)
		if _, err := n.fsys.vol.Setattr(ctx, n.ino, engine.SetAttr{Size: &zero}); err != nil {
			n.fsys.vol.Release(n.ino)
			return nil, 0, errno(err)
		}
	}
	return &handle{fsys: n.fsys, ino: n.ino}, n.fsys.openFlags(), 0
}

func (n *node) Fsync(ctx context.Context, f fs.FileHandle, flags uint32) syscall.Errno {
	return n.fsys.barrier(ctx)
}

func (f *FS) barrier(ctx context.Context) syscall.Errno {
	if f.opts.Barrier == nil {
		return 0
	}
	t := time.Now()
	return track("fsync", t, f.opts.Barrier(ctx))
}

func (n *node) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	st := n.fsys.vol.Stats()
	const bs = 4096
	out.Bsize = bs
	out.Frsize = bs
	out.Blocks = 1 << 40 / bs
	used := st.LogicalBytes / bs
	out.Bfree = out.Blocks - min(used, out.Blocks)
	out.Bavail = out.Bfree
	out.Files = 1 << 32
	out.Ffree = out.Files - (st.Files + st.Dirs + st.Symlinks)
	out.NameLen = core.MaxNameLen
	return 0
}

func (n *node) Getxattr(ctx context.Context, attr string, dest []byte) (uint32, syscall.Errno) {
	v, err := n.fsys.vol.GetXattr(ctx, n.ino, attr)
	if err != nil {
		return 0, errno(err)
	}
	if len(dest) < len(v) {
		return uint32(len(v)), syscall.ERANGE
	}
	return uint32(copy(dest, v)), 0
}

func (n *node) Setxattr(ctx context.Context, attr string, data []byte, flags uint32) syscall.Errno {
	return errno(n.fsys.vol.SetXattr(ctx, n.ino, attr, data, flags))
}

func (n *node) Listxattr(ctx context.Context, dest []byte) (uint32, syscall.Errno) {
	names, err := n.fsys.vol.ListXattr(ctx, n.ino)
	if err != nil {
		return 0, errno(err)
	}
	size := 0
	for _, nm := range names {
		size += len(nm) + 1
	}
	if len(dest) < size {
		return uint32(size), syscall.ERANGE
	}
	off := 0
	for _, nm := range names {
		off += copy(dest[off:], nm)
		dest[off] = 0
		off++
	}
	return uint32(size), 0
}

func (n *node) Removexattr(ctx context.Context, attr string) syscall.Errno {
	return errno(n.fsys.vol.RemoveXattr(ctx, n.ino, attr))
}

// handle is an open file.
type handle struct {
	fsys *FS
	ino  core.Ino
	ra   engine.ReadAhead
}

var (
	_ fs.FileReader   = (*handle)(nil)
	_ fs.FileWriter   = (*handle)(nil)
	_ fs.FileFlusher  = (*handle)(nil)
	_ fs.FileFsyncer  = (*handle)(nil)
	_ fs.FileReleaser = (*handle)(nil)
	_ fs.FileLseeker  = (*handle)(nil)
)

func (h *handle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	t := time.Now()
	n, err := h.fsys.vol.Read(ctx, h.ino, dest, off, &h.ra)
	if e := track("read", t, err); e != 0 {
		return nil, e
	}
	return fuse.ReadResultData(dest[:n]), 0
}

func (h *handle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	t := time.Now()
	n, err := h.fsys.vol.Write(ctx, h.ino, data, off)
	if e := track("write", t, err); e != 0 {
		return uint32(n), e
	}
	return uint32(n), 0
}

// Flush returns ENOSYS so the kernel stops sending FLUSH on every close():
// writes are buffered in the local spool and have no close-time errors to
// report, and POSIX locks are not forwarded to the daemon.
func (h *handle) Flush(ctx context.Context) syscall.Errno { return syscall.ENOSYS }

func (h *handle) Fsync(ctx context.Context, flags uint32) syscall.Errno { return h.fsys.barrier(ctx) }

func (h *handle) Release(ctx context.Context) syscall.Errno {
	h.fsys.vol.Release(h.ino)
	return 0
}

func (h *handle) Lseek(ctx context.Context, off uint64, whence uint32) (uint64, syscall.Errno) {
	const seekData, seekHole = 3, 4
	if whence != seekData && whence != seekHole {
		return 0, syscall.EINVAL
	}
	r, err := h.fsys.vol.SeekData(ctx, h.ino, off, int(whence))
	return r, errno(err)
}
