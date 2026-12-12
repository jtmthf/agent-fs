package engine

import (
	"context"
	"errors"
	"io"
	"path"
	"strings"
	"sync"
	"syscall"

	"agentfs/internal/core"
)

// maxSymlinkHops bounds symlink resolution (Linux uses 40).
const maxSymlinkHops = 40

// splitPath cleans an API path into components. Paths are always relative
// to the filesystem root: ".." cannot climb above it.
func splitPath(p string) []string {
	p = path.Clean("/" + p)
	if p == "/" {
		return nil
	}
	return strings.Split(p[1:], "/")
}

// Resolve walks an absolute path from the filesystem root. Symlinks in
// intermediate components are followed (and in the final component if
// follow is set); absolute targets are interpreted relative to the
// filesystem root, so resolution can never leave the filesystem.
func (v *Volume) Resolve(ctx context.Context, p string, follow bool) (core.Ino, Attr, error) {
	hops := 0
	return v.resolve(ctx, core.RootIno, splitPath(p), follow, &hops)
}

func (v *Volume) resolve(ctx context.Context, start core.Ino, parts []string, follow bool, hops *int) (core.Ino, Attr, error) {
	cur := start
	attr, err := v.Getattr(ctx, cur)
	if err != nil {
		return 0, Attr{}, err
	}
	// Track parents for "..".
	stack := []core.Ino{}
	for i := 0; i < len(parts); i++ {
		name := parts[i]
		if name == "" || name == "." {
			continue
		}
		if name == ".." {
			if len(stack) > 0 {
				cur = stack[len(stack)-1]
				stack = stack[:len(stack)-1]
			} else {
				cur = core.RootIno
			}
			continue
		}
		if attr.Type != core.TypeDir {
			return 0, Attr{}, syscall.ENOTDIR
		}
		a, err := v.Lookup(ctx, cur, name)
		if err != nil {
			return 0, Attr{}, err
		}
		last := i == len(parts)-1
		if a.Type == core.TypeSymlink && (!last || follow) {
			*hops++
			if *hops > maxSymlinkHops {
				return 0, Attr{}, syscall.ELOOP
			}
			target := a.Target
			var base core.Ino
			var rest []string
			if strings.HasPrefix(target, "/") {
				base = core.RootIno
				stack = stack[:0]
			} else {
				base = cur
			}
			rest = append(splitRel(target), parts[i+1:]...)
			// Resolve the remainder from the link's directory.
			return v.resolveWithStack(ctx, base, stack, rest, follow, hops)
		}
		stack = append(stack, cur)
		cur, attr = a.Ino, a
	}
	return cur, attr, nil
}

func (v *Volume) resolveWithStack(ctx context.Context, base core.Ino, stack []core.Ino, parts []string, follow bool, hops *int) (core.Ino, Attr, error) {
	// Collapse leading ".." against the existing stack, then resolve.
	for len(parts) > 0 && (parts[0] == ".." || parts[0] == "." || parts[0] == "") {
		if parts[0] == ".." {
			if len(stack) > 0 {
				base = stack[len(stack)-1]
				stack = stack[:len(stack)-1]
			} else {
				base = core.RootIno
			}
		}
		parts = parts[1:]
	}
	return v.resolve(ctx, base, parts, follow, hops)
}

func splitRel(t string) []string {
	var out []string
	for _, s := range strings.Split(t, "/") {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

// ResolveParent resolves the directory containing p and returns it with
// the final component name.
func (v *Volume) ResolveParent(ctx context.Context, p string) (core.Ino, string, error) {
	parts := splitPath(p)
	if len(parts) == 0 {
		return 0, "", syscall.EINVAL
	}
	hops := 0
	dir, a, err := v.resolve(ctx, core.RootIno, parts[:len(parts)-1], true, &hops)
	if err != nil {
		return 0, "", err
	}
	if a.Type != core.TypeDir {
		return 0, "", syscall.ENOTDIR
	}
	return dir, parts[len(parts)-1], nil
}

// ReadFile returns the whole contents of a file (bounded by limit; 0 = no
// limit).
func (v *Volume) ReadFile(ctx context.Context, p string, limit int64) ([]byte, error) {
	ino, a, err := v.Resolve(ctx, p, true)
	if err != nil {
		return nil, err
	}
	if a.Type != core.TypeReg {
		return nil, syscall.EISDIR
	}
	if limit > 0 && int64(a.Size) > limit {
		return nil, syscall.EFBIG
	}
	buf := make([]byte, a.Size)
	n, err := v.Read(ctx, ino, buf, 0, nil)
	if err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// ReadAtPath reads a byte range of a file.
func (v *Volume) ReadAtPath(ctx context.Context, p string, off, n int64) ([]byte, error) {
	ino, a, err := v.Resolve(ctx, p, true)
	if err != nil {
		return nil, err
	}
	if a.Type != core.TypeReg {
		return nil, syscall.EISDIR
	}
	if off >= int64(a.Size) {
		return nil, nil
	}
	n = min(n, int64(a.Size)-off)
	buf := make([]byte, n)
	k, err := v.Read(ctx, ino, buf, off, nil)
	return buf[:k], err
}

// WriteOptions control WriteFile.
type WriteOptions struct {
	Mode      uint32
	Uid, Gid  uint32
	MkdirAll  bool
	Exclusive bool // fail if the file exists
	Append    bool
}

// WriteFile creates or replaces a file's contents.
func (v *Volume) WriteFile(ctx context.Context, p string, r io.Reader, o WriteOptions) (Attr, error) {
	if o.Mode == 0 {
		o.Mode = 0o644
	}
	if o.MkdirAll {
		if err := v.MkdirAll(ctx, path.Dir(path.Clean("/"+p)), 0o755, o.Uid, o.Gid); err != nil {
			return Attr{}, err
		}
	}
	dir, name, err := v.ResolveParent(ctx, p)
	if err != nil {
		return Attr{}, err
	}
	a, _, err := v.Create(ctx, dir, name, NewInode{Type: core.TypeReg, Mode: o.Mode, Uid: o.Uid, Gid: o.Gid}, o.Exclusive)
	if err != nil {
		return Attr{}, err
	}
	if a.Type != core.TypeReg {
		return Attr{}, syscall.EISDIR
	}
	var off int64
	if o.Append {
		off = int64(a.Size)
	} else {
		zero := uint64(0)
		if _, err := v.Setattr(ctx, a.Ino, SetAttr{Size: &zero}); err != nil {
			return Attr{}, err
		}
	}
	buf := make([]byte, 1<<20)
	for {
		k, rerr := io.ReadFull(r, buf)
		if k > 0 {
			if _, err := v.Write(ctx, a.Ino, buf[:k], off); err != nil {
				return Attr{}, err
			}
			off += int64(k)
		}
		if rerr == io.EOF || errors.Is(rerr, io.ErrUnexpectedEOF) {
			break
		}
		if rerr != nil {
			return Attr{}, rerr
		}
	}
	return v.Getattr(ctx, a.Ino)
}

// MkdirAll creates a directory and any missing parents.
func (v *Volume) MkdirAll(ctx context.Context, p string, mode uint32, uid, gid uint32) error {
	cur := core.RootIno
	for _, name := range splitPath(p) {
		a, err := v.Lookup(ctx, cur, name)
		if errors.Is(err, syscall.ENOENT) {
			a, _, err = v.Create(ctx, cur, name, NewInode{Type: core.TypeDir, Mode: mode, Uid: uid, Gid: gid}, true)
			if errors.Is(err, syscall.EEXIST) {
				a, err = v.Lookup(ctx, cur, name)
			}
		}
		if err != nil {
			return err
		}
		if a.Type == core.TypeSymlink {
			ino, ta, err := v.Resolve(ctx, v.pathFromIno(cur)+"/"+name, true)
			if err != nil {
				return err
			}
			a.Ino, a.Type = ino, ta.Type
		}
		if a.Type != core.TypeDir {
			return syscall.ENOTDIR
		}
		cur = a.Ino
	}
	return nil
}

func (v *Volume) pathFromIno(ino core.Ino) string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	n, ok := v.byIno[ino]
	if !ok {
		return "/"
	}
	p := v.pathOf(n)
	if p == "/" {
		return ""
	}
	return p
}

// Remove deletes a file, symlink or (with recursive) a directory tree.
func (v *Volume) Remove(ctx context.Context, p string, recursive bool) error {
	dir, name, err := v.ResolveParent(ctx, p)
	if err != nil {
		return err
	}
	a, err := v.Lookup(ctx, dir, name)
	if err != nil {
		return err
	}
	if a.Type != core.TypeDir {
		return v.Unlink(ctx, dir, name)
	}
	if recursive {
		if err := v.removeChildren(ctx, a.Ino); err != nil {
			return err
		}
	}
	return v.Rmdir(ctx, dir, name)
}

func (v *Volume) removeChildren(ctx context.Context, dir core.Ino) error {
	ents, err := v.Readdir(ctx, dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if e.Type == core.TypeDir {
			if err := v.removeChildren(ctx, e.Ino); err != nil {
				return err
			}
			if err := v.Rmdir(ctx, dir, e.Name); err != nil {
				return err
			}
		} else if err := v.Unlink(ctx, dir, e.Name); err != nil {
			return err
		}
	}
	return nil
}

// RenamePath renames old to new within the filesystem.
func (v *Volume) RenamePath(ctx context.Context, oldp, newp string, flags uint32) error {
	od, on, err := v.ResolveParent(ctx, oldp)
	if err != nil {
		return err
	}
	nd, nn, err := v.ResolveParent(ctx, newp)
	if err != nil {
		return err
	}
	return v.Rename(ctx, od, on, nd, nn, flags)
}

// WalkFunc is called for every entry during Walk. Returning SkipDir from a
// directory skips its contents.
type WalkFunc func(p string, a Attr) error

var SkipDir = errors.New("skip directory")

// Walk visits the tree under root in lexical order without following
// symlinks.
func (v *Volume) Walk(ctx context.Context, root string, fn WalkFunc) error {
	ino, a, err := v.Resolve(ctx, root, true)
	if err != nil {
		return err
	}
	root = path.Clean("/" + root)
	if err := fn(root, a); err != nil {
		if errors.Is(err, SkipDir) {
			return nil
		}
		return err
	}
	if a.Type != core.TypeDir {
		return nil
	}
	return v.walk(ctx, ino, root, fn)
}

func (v *Volume) walk(ctx context.Context, dir core.Ino, p string, fn WalkFunc) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ents, err := v.Readdir(ctx, dir)
	if err != nil {
		return err
	}
	for _, e := range ents {
		cp := path.Join(p, e.Name)
		a, err := v.Getattr(ctx, e.Ino)
		if err != nil {
			return err
		}
		if err := fn(cp, a); err != nil {
			if errors.Is(err, SkipDir) {
				continue
			}
			return err
		}
		if e.Type == core.TypeDir {
			if err := v.walk(ctx, e.Ino, cp, fn); err != nil {
				return err
			}
		}
	}
	return nil
}

// PrewarmStats reports what Prewarm loaded.
type PrewarmStats struct {
	Dirs  int   `json:"dirs"`
	Files int   `json:"files"`
	Bytes int64 `json:"bytes"`
}

// Prewarm hydrates the tree under root into the local caches: directory
// nodes always, file contents if content is set (bounded by maxFile).
func (v *Volume) Prewarm(ctx context.Context, root string, content bool, maxFile int64, concurrency int) (PrewarmStats, error) {
	var st PrewarmStats
	if concurrency <= 0 {
		concurrency = 16
	}
	type job struct {
		ino  core.Ino
		size int64
	}
	jobs := make(chan job, 1024)
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 1<<20)
			for j := range jobs {
				for off := int64(0); off < j.size; off += int64(len(buf)) {
					n, err := v.Read(ctx, j.ino, buf, off, nil)
					if err != nil || n == 0 {
						break
					}
				}
				mu.Lock()
				st.Files++
				st.Bytes += j.size
				mu.Unlock()
			}
		}()
	}
	err := v.Walk(ctx, root, func(p string, a Attr) error {
		if a.Type == core.TypeDir {
			mu.Lock()
			st.Dirs++
			mu.Unlock()
		} else if content && a.Type == core.TypeReg && (maxFile <= 0 || int64(a.Size) <= maxFile) {
			select {
			case jobs <- job{a.Ino, int64(a.Size)}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	close(jobs)
	wg.Wait()
	return st, err
}
