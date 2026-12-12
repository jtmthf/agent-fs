package engine

import (
	"context"
	"io"
	"os"
	"sort"
	"syscall"

	"agentfs/internal/core"
	"agentfs/internal/objects"
	"agentfs/internal/obs"
)

// ivset is a sorted set of disjoint half-open intervals.
type ivset []iv

type iv struct{ s, e uint64 }

func (x *ivset) add(s, e uint64) {
	if s >= e {
		return
	}
	in := *x
	// First interval that ends at or after s (touching intervals merge).
	i := sort.Search(len(in), func(i int) bool { return in[i].e >= s })
	j := i
	for j < len(in) && in[j].s <= e {
		s = min(s, in[j].s)
		e = max(e, in[j].e)
		j++
	}
	out := append(in[:i:i], iv{s, e})
	out = append(out, in[j:]...)
	*x = out
}

// clip removes everything at or beyond limit.
func (x *ivset) clip(limit uint64) {
	in := *x
	out := in[:0]
	for _, r := range in {
		if r.s >= limit {
			break
		}
		if r.e > limit {
			r.e = limit
		}
		out = append(out, r)
	}
	*x = out
}

// find returns the interval containing p, or the index of the next one.
func (x ivset) find(p uint64) (int, bool) {
	i := sort.Search(len(x), func(i int) bool { return x[i].e > p })
	return i, i < len(x) && x[i].s <= p
}

// fileData holds a file's uncommitted writes.
type fileData struct {
	f       *spool // sparse spool; offsets equal file offsets
	dirty   ivset  // ranges whose current bytes are in the spool
	baseLim uint64 // committed content is visible only below this offset
}

func (d *fileData) close() {
	if d != nil && d.f != nil {
		d.f.close()
		d.f = nil
	}
}

// spoolMemMax: spools stay in memory until their extent passes this size,
// then move to a sparse temp file. Most source files never touch disk
// twice (once in the spool, once in the cache), and creating or deleting
// many small files costs no extra local file operations.
const spoolMemMax = 256 << 10

// spool holds a file's uncommitted bytes. Access is serialized by the
// volume lock (reads under RLock, writes under Lock).
type spool struct {
	dir string
	mem []byte
	f   *os.File
}

func (s *spool) ReadAt(p []byte, off int64) (int, error) {
	if s.f != nil {
		return s.f.ReadAt(p, off)
	}
	if off >= int64(len(s.mem)) {
		return 0, io.EOF
	}
	n := copy(p, s.mem[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (s *spool) WriteAt(p []byte, off int64) (int, error) {
	end := off + int64(len(p))
	if s.f == nil && end > spoolMemMax {
		f, err := os.CreateTemp(s.dir, "f-")
		if err != nil {
			return 0, err
		}
		if _, err := f.WriteAt(s.mem, 0); err != nil {
			f.Close()
			os.Remove(f.Name())
			return 0, err
		}
		s.f, s.mem = f, nil
	}
	if s.f != nil {
		return s.f.WriteAt(p, off)
	}
	if end > int64(len(s.mem)) {
		if end > int64(cap(s.mem)) {
			grown := make([]byte, end, max(end, int64(cap(s.mem))*2))
			copy(grown, s.mem)
			s.mem = grown
		} else {
			old := len(s.mem)
			s.mem = s.mem[:end]
			clear(s.mem[old:]) // bytes left from before a truncate
		}
	}
	return copy(s.mem[off:], p), nil
}

func (s *spool) Truncate(size int64) error {
	if s.f != nil {
		return s.f.Truncate(size)
	}
	if size < int64(len(s.mem)) {
		s.mem = s.mem[:size]
	}
	// Growing needs nothing: unwritten bytes read as zero (outside dirty ranges).
	return nil
}

func (s *spool) close() {
	if s.f != nil {
		name := s.f.Name()
		s.f.Close()
		os.Remove(name)
		s.f = nil
	}
	s.mem = nil
}

func (v *Volume) ensureData(n *node) (*fileData, error) {
	if n.data != nil {
		return n.data, nil
	}
	n.data = &fileData{f: &spool{dir: v.spoolDir}, baseLim: n.attr.Size}
	v.dirtyFiles[n] = struct{}{}
	return n.data, nil
}

// Open registers an open handle (keeps unlinked inodes alive).
func (v *Volume) Open(ctx context.Context, ino core.Ino) (Attr, error) {
	if err := v.ensureContent(ctx, ino); err != nil {
		return Attr{}, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	n, err := v.node(ino)
	if err != nil {
		return Attr{}, err
	}
	n.open++
	return v.attrOf(n), nil
}

// Release drops an open handle.
func (v *Volume) Release(ino core.Ino) {
	v.mu.Lock()
	defer v.mu.Unlock()
	n, ok := v.byIno[ino]
	if !ok {
		return
	}
	if n.open > 0 {
		n.open--
	}
	if n.open == 0 && n.attr.Nlink == 0 && !n.kref && n != v.root {
		v.forget(n)
	}
}

// Hold records that the kernel references ino (a FUSE inode exists for
// it). An unlinked inode stays reachable by number until Unhold, so a path
// resolved just before a rename-over or unlink can still be opened, as on
// a local filesystem, instead of failing with ESTALE.
func (v *Volume) Hold(ino core.Ino) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if n, ok := v.byIno[ino]; ok {
		n.kref = true
	}
}

// Unhold drops the kernel's reference (FUSE FORGET) and releases the inode
// if nothing else keeps it alive.
func (v *Volume) Unhold(ino core.Ino) {
	v.mu.Lock()
	defer v.mu.Unlock()
	n, ok := v.byIno[ino]
	if !ok {
		return
	}
	n.kref = false
	if n.open == 0 && n.attr.Nlink == 0 && n != v.root {
		v.forget(n)
	}
}

// remoteSeg is a piece of a read served from a committed chunk.
type remoteSeg struct {
	ref  core.Ref
	coff int64 // offset within the chunk
	dst  []byte
}

// ReadAhead tracks sequential access for one open handle.
type ReadAhead struct {
	next uint64
	seq  int
}

// Read reads into p at off and returns the byte count (short at EOF).
func (v *Volume) Read(ctx context.Context, ino core.Ino, p []byte, off int64, ra *ReadAhead) (int, error) {
	n, err := v.read(ctx, ino, p, off, ra)
	// Logical bytes served; with physical_read this gives read amplification.
	obs.DataBytes.Add(ctx, "logical_read", int64(n))
	return n, err
}

func (v *Volume) read(ctx context.Context, ino core.Ino, p []byte, off int64, ra *ReadAhead) (int, error) {
	if err := v.ensureContent(ctx, ino); err != nil {
		return 0, err
	}
	v.mu.RLock()
	n, err := v.node(ino)
	if err != nil {
		v.mu.RUnlock()
		return 0, err
	}
	if n.attr.Type == core.TypeDir {
		v.mu.RUnlock()
		return 0, syscall.EISDIR
	}
	size := n.attr.Size
	if off < 0 || uint64(off) >= size {
		v.mu.RUnlock()
		return 0, nil
	}
	end := min(uint64(off)+uint64(len(p)), size)
	p = p[:end-uint64(off)]
	var remote []remoteSeg
	err = v.readPlanLocked(n, p, uint64(off), &remote)
	var prefetch []core.Ref
	if ra != nil && v.env.Config.ReadAhead > 0 && !n.manifestPending() {
		if uint64(off) == ra.next {
			ra.seq++
		} else {
			ra.seq = 0
		}
		ra.next = end
		if ra.seq >= 1 {
			prefetch = nextExtents(n.content.Extents, end, v.env.Config.ReadAhead*min(ra.seq, 4))
		}
	}
	v.mu.RUnlock()
	if err != nil {
		return 0, err
	}
	for _, s := range remote {
		got, err := v.env.Reader.ReadAt(ctx, s.ref, s.dst, s.coff)
		if err != nil {
			return 0, err
		}
		clear(s.dst[got:])
	}
	if len(prefetch) > 0 {
		v.env.Reader.Prefetch(prefetch, objects.KindChunk)
	}
	return len(p), nil
}

func (n *node) manifestPending() bool { return !n.manifest }

func nextExtents(xs []core.Extent, from uint64, k int) []core.Ref {
	i := sort.Search(len(xs), func(i int) bool { return xs[i].End() > from })
	var out []core.Ref
	for ; i < len(xs) && len(out) < k; i++ {
		out = append(out, xs[i].Chunk)
	}
	return out
}

// readPlanLocked fills p (file range [off, off+len(p))) from the spool and
// inline content immediately, and appends committed-chunk pieces to remote.
// Caller holds v.mu (read or write) and has resolved the manifest.
func (v *Volume) readPlanLocked(n *node, p []byte, off uint64, remote *[]remoteSeg) error {
	d := n.data
	baseLim := n.attr.Size
	if d != nil {
		baseLim = d.baseLim
	}
	pos, end := off, off+uint64(len(p))
	for pos < end {
		next := end
		if d != nil {
			if i, in := d.dirty.find(pos); in {
				e := min(d.dirty[i].e, end)
				buf := p[pos-off : e-off]
				k, err := d.f.ReadAt(buf, int64(pos))
				if err != nil && err != io.EOF {
					return err
				}
				clear(buf[k:])
				pos = e
				continue
			} else if i < len(d.dirty) {
				next = min(next, d.dirty[i].s)
			}
		}
		// [pos, next) comes from committed content below baseLim, else zeros.
		bend := min(next, baseLim)
		if pos < bend {
			v.basePlan(n, p[pos-off:bend-off], pos, remote)
		}
		if lo := max(pos, bend); lo < next {
			clear(p[lo-off : next-off])
		}
		pos = next
	}
	return nil
}

// basePlan maps file range [off, off+len(p)) onto committed content.
func (v *Volume) basePlan(n *node, p []byte, off uint64, remote *[]remoteSeg) {
	c := &n.content
	if len(c.Inline) > 0 || len(c.Extents) == 0 {
		k := 0
		if off < uint64(len(c.Inline)) {
			k = copy(p, c.Inline[off:])
		}
		clear(p[k:])
		return
	}
	xs := c.Extents
	end := off + uint64(len(p))
	i := sort.Search(len(xs), func(i int) bool { return xs[i].End() > off })
	pos := off
	for ; pos < end && i < len(xs) && xs[i].Off < end; i++ {
		x := xs[i]
		if x.Off > pos { // hole
			clear(p[pos-off : x.Off-off])
			pos = x.Off
		}
		e := min(x.End(), end)
		*remote = append(*remote, remoteSeg{ref: x.Chunk, coff: int64(pos - x.Off), dst: p[pos-off : e-off]})
		pos = e
	}
	if pos < end {
		clear(p[pos-off:])
	}
}

// Write writes p at off.
func (v *Volume) Write(ctx context.Context, ino core.Ino, p []byte, off int64) (int, error) {
	if v.readOnly {
		return 0, ErrReadOnly
	}
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if uint64(off)+uint64(len(p)) > MaxFileSize {
		return 0, syscall.EFBIG
	}
	if err := v.ensureContent(ctx, ino); err != nil {
		return 0, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	n, err := v.node(ino)
	if err != nil {
		return 0, err
	}
	if n.attr.Type != core.TypeReg {
		return 0, syscall.EINVAL
	}
	d, err := v.ensureData(n)
	if err != nil {
		return 0, err
	}
	k, err := d.f.WriteAt(p, off)
	if k > 0 {
		end := uint64(off) + uint64(k)
		d.dirty.add(uint64(off), end)
		if end > n.attr.Size {
			v.stats.LogicalBytes += end - n.attr.Size
			n.attr.Size = end
		}
		t := now()
		n.attr.Mtime, n.attr.Ctime = t, t
		// Writing clears setuid/setgid like most local filesystems.
		n.attr.Mode &^= 0o6000
		v.touch(n)
		if n.parent != nil {
			v.notify(n.parent, n.name, EventWrite)
		}
	}
	return k, err
}

// MaxFileSize bounds a single file (protects against runaway sparse files).
const MaxFileSize = 1 << 42 // 4 TiB

func (v *Volume) truncate(n *node, size uint64) error {
	if size > MaxFileSize {
		return syscall.EFBIG
	}
	if size == n.attr.Size {
		return nil
	}
	d, err := v.ensureData(n)
	if err != nil {
		return err
	}
	if size < n.attr.Size {
		d.dirty.clip(size)
		d.baseLim = min(d.baseLim, size)
		if err := d.f.Truncate(int64(size)); err != nil {
			return err
		}
		v.stats.LogicalBytes -= n.attr.Size - size
	} else {
		v.stats.LogicalBytes += size - n.attr.Size
	}
	n.attr.Size = size
	n.attr.Mtime = now()
	return nil
}

// SeekData implements SEEK_DATA/SEEK_HOLE over committed extents and dirty
// ranges. whence: 3 = SEEK_DATA, 4 = SEEK_HOLE.
func (v *Volume) SeekData(ctx context.Context, ino core.Ino, off uint64, whence int) (uint64, error) {
	if err := v.ensureContent(ctx, ino); err != nil {
		return 0, err
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	n, err := v.node(ino)
	if err != nil {
		return 0, err
	}
	size := n.attr.Size
	if off >= size {
		return 0, syscall.ENXIO
	}
	// Collect data intervals.
	var data ivset
	baseLim := size
	if n.data != nil {
		baseLim = n.data.baseLim
		for _, r := range n.data.dirty {
			data.add(r.s, r.e)
		}
	}
	if len(n.content.Inline) > 0 {
		data.add(0, min(uint64(len(n.content.Inline)), baseLim))
	}
	for _, x := range n.content.Extents {
		if x.Off < baseLim {
			data.add(x.Off, min(x.End(), baseLim))
		}
	}
	i, in := data.find(off)
	if whence == 3 { // SEEK_DATA
		if in {
			return off, nil
		}
		if i < len(data) {
			return data[i].s, nil
		}
		return 0, syscall.ENXIO
	}
	if in {
		return min(data[i].e, size), nil
	}
	return off, nil
}
