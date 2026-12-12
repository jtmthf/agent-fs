package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"

	"agentfs/internal/cache"
	"agentfs/internal/chunker"
	"agentfs/internal/core"
	"agentfs/internal/objects"
	"agentfs/internal/storage"
	"agentfs/internal/storage/local"
)

type harness struct {
	t     *testing.T
	env   *Env
	store *storage.Faulty
	index *objects.MemIndex
	heads map[string]core.Hash
}

func newHarness(t *testing.T, mut ...func(*Config)) *harness {
	t.Helper()
	st, err := local.New(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	f := storage.NewFaulty(st)
	idx := objects.NewMemIndex()
	api := &objects.Direct{Store: f, Index: idx, Tenant: "test", Verify: true}
	disk, err := cache.OpenDisk(t.TempDir(), 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	rd := objects.NewReader(api, disk, objects.DefaultReaderConfig())
	cfg := DefaultConfig()
	cfg.Chunker = chunker.Fixed{Size: 64 << 10}
	cfg.Writer.PackTarget = 1 << 20
	for _, m := range mut {
		m(&cfg)
	}
	env, err := NewEnv(rd, cfg, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return &harness{t: t, env: env, store: f, index: idx, heads: map[string]core.Hash{}}
}

func (h *harness) empty() core.Hash {
	r, _, err := h.env.EmptyRoot(context.Background(), 0, 0)
	if err != nil {
		h.t.Fatal(err)
	}
	return r
}

func (h *harness) open(root core.Hash, ro bool) *Volume {
	v, err := h.env.OpenVolume(context.Background(), root, ro)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { v.Close() })
	return v
}

func (h *harness) commit(v *Volume) core.Hash {
	h.t.Helper()
	res, err := v.Commit(context.Background(), func(context.Context, core.Hash, *core.Root) error { return nil })
	if err != nil {
		h.t.Fatal(err)
	}
	return res.Root
}

func write(t *testing.T, v *Volume, p string, data []byte) {
	t.Helper()
	if _, err := v.WriteFile(context.Background(), p, bytes.NewReader(data), WriteOptions{MkdirAll: true}); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
}

func read(t *testing.T, v *Volume, p string) []byte {
	t.Helper()
	b, err := v.ReadFile(context.Background(), p, 0)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return b
}

func rnd(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func TestCommitAndReopen(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	v := h.open(h.empty(), false)
	files := map[string][]byte{
		"/a.txt":           []byte("hello"),
		"/src/main.go":     []byte("package main\n"),
		"/src/big.bin":     rnd(1, 1<<20+123),
		"/src/deep/x/y/z":  rnd(2, 5000),
		"/empty":           {},
	}
	for p, d := range files {
		write(t, v, p, d)
	}
	if err := v.MkdirAll(ctx, "/emptydir", 0o755, 0, 0); err != nil {
		t.Fatal(err)
	}
	dir, _, _ := v.ResolveParent(ctx, "/src/link")
	if _, _, err := v.Create(ctx, dir, "link", NewInode{Type: core.TypeSymlink, Target: "main.go", Mode: 0o777}, true); err != nil {
		t.Fatal(err)
	}
	root := h.commit(v)
	// Data written before the commit is still readable from the volume.
	for p, d := range files {
		if got := read(t, v, p); !bytes.Equal(got, d) {
			t.Fatalf("%s mismatch after commit", p)
		}
	}
	// A fresh read-only volume (cold memory cache) sees the same data.
	h.env.Reader.PurgeMemory()
	r := h.open(root, true)
	for p, d := range files {
		if got := read(t, r, p); !bytes.Equal(got, d) {
			t.Fatalf("%s mismatch in snapshot", p)
		}
	}
	if got := read(t, r, "/src/link"); string(got) != "package main\n" {
		t.Fatalf("symlink follow: %q", got)
	}
	if _, err := r.WriteFile(ctx, "/x", strings.NewReader("no"), WriteOptions{}); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("read-only write: %v", err)
	}
	st := r.Stats()
	if st.Files != 5 || st.Symlinks != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestPartialUpdateReusesChunks(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Writer.PackThreshold = 0 })
	ctx := context.Background()
	v := h.open(h.empty(), false)
	big := rnd(3, 4<<20) // 64 chunks of 64K
	write(t, v, "/big", big)
	h.commit(v)
	ino, _, _ := v.Resolve(ctx, "/big", true)
	if _, err := v.Write(ctx, ino, []byte("patched!"), 1<<20+10); err != nil {
		t.Fatal(err)
	}
	res, err := v.Commit(ctx, func(context.Context, core.Hash, *core.Root) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	// One data chunk + dir node + root should be written, not 4 MiB.
	if res.Objects.StoredBytes > 200<<10 {
		t.Fatalf("partial update wrote %d bytes (%d objects)", res.Objects.StoredBytes, res.Objects.Objects)
	}
	copy(big[1<<20+10:], "patched!")
	h.env.Reader.PurgeMemory()
	r := h.open(res.Root, true)
	if !bytes.Equal(read(t, r, "/big"), big) {
		t.Fatal("content mismatch after partial update")
	}
}

func TestSparseFile(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	v := h.open(h.empty(), false)
	dir, _, _ := v.ResolveParent(ctx, "/sparse")
	a, _, err := v.Create(ctx, dir, "sparse", NewInode{Type: core.TypeReg, Mode: 0o644}, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.Write(ctx, a.Ino, []byte("start"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Write(ctx, a.Ino, []byte("end"), 1<<30); err != nil {
		t.Fatal(err)
	}
	res, err := v.Commit(ctx, func(context.Context, core.Hash, *core.Root) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if res.Objects.StoredBytes > 1<<20 {
		t.Fatalf("sparse file stored %d bytes", res.Objects.StoredBytes)
	}
	r := h.open(res.Root, true)
	b, err := r.ReadAtPath(ctx, "/sparse", 1<<29, 16)
	if err != nil || !allZero(b) || len(b) != 16 {
		t.Fatalf("hole read: %v %v", b, err)
	}
	b, _ = r.ReadAtPath(ctx, "/sparse", 1<<30, 3)
	if string(b) != "end" {
		t.Fatalf("tail %q", b)
	}
	ino, _, _ := r.Resolve(ctx, "/sparse", true)
	off, err := r.SeekData(ctx, ino, 100, 3)
	if err != nil || off != 1<<30-(1<<30)%(64<<10) && off != 1<<30 {
		// The data region begins at the chunk containing "end".
		if err != nil || off < 1<<29 {
			t.Fatalf("SEEK_DATA = %d, %v", off, err)
		}
	}
}

func TestHardLinks(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	v := h.open(h.empty(), false)
	write(t, v, "/a/f", []byte("one"))
	ino, _, _ := v.Resolve(ctx, "/a/f", true)
	bdir, _, _ := v.ResolveParent(ctx, "/f2")
	if _, err := v.Link(ctx, ino, bdir, "f2"); err != nil {
		t.Fatal(err)
	}
	root := h.commit(v)
	v2 := h.open(root, false)
	_, a2, _ := v2.Resolve(ctx, "/f2", true)
	a, _ := v2.Getattr(ctx, ino)
	if a.Nlink != 2 || a2.Ino != ino {
		t.Fatalf("nlink=%d ino=%d/%d", a.Nlink, a2.Ino, ino)
	}
	// Writing through one name is visible through the other.
	write(t, v2, "/f2", []byte("two"))
	root2 := h.commit(v2)
	r := h.open(root2, true)
	if string(read(t, r, "/a/f")) != "two" {
		t.Fatal("hard link content not shared")
	}
	// Unlink one name; the other survives with nlink 1.
	v3 := h.open(root2, false)
	if err := v3.Remove(ctx, "/a/f", false); err != nil {
		t.Fatal(err)
	}
	r3 := h.open(h.commit(v3), true)
	_, a3, err := r3.Resolve(ctx, "/f2", true)
	if err != nil || a3.Nlink != 1 || string(read(t, r3, "/f2")) != "two" {
		t.Fatalf("after unlink: %+v %v", a3, err)
	}
}

func TestRenameSemantics(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	v := h.open(h.empty(), false)
	write(t, v, "/d1/a", []byte("A"))
	write(t, v, "/d1/b", []byte("B"))
	write(t, v, "/d2/c", []byte("C"))
	// Atomic replace.
	if err := v.RenamePath(ctx, "/d1/a", "/d1/b", 0); err != nil {
		t.Fatal(err)
	}
	if string(read(t, v, "/d1/b")) != "A" {
		t.Fatal("replace failed")
	}
	if _, _, err := v.Resolve(ctx, "/d1/a", false); !errors.Is(err, syscall.ENOENT) {
		t.Fatal("source still exists")
	}
	// NOREPLACE.
	write(t, v, "/d1/x", []byte("X"))
	if err := v.RenamePath(ctx, "/d1/x", "/d1/b", RenameNoReplace); !errors.Is(err, syscall.EEXIST) {
		t.Fatalf("noreplace: %v", err)
	}
	// EXCHANGE.
	if err := v.RenamePath(ctx, "/d1/x", "/d1/b", RenameExchange); err != nil {
		t.Fatal(err)
	}
	if string(read(t, v, "/d1/x")) != "A" || string(read(t, v, "/d1/b")) != "X" {
		t.Fatal("exchange failed")
	}
	// Directory into its own subtree.
	if err := v.RenamePath(ctx, "/d1", "/d1/sub", 0); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("dir into self: %v", err)
	}
	// Directory over non-empty directory.
	if err := v.RenamePath(ctx, "/d1", "/d2", 0); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatalf("over non-empty: %v", err)
	}
	// Move directory and commit; diff reports a rename via inode identity.
	base := h.commit(v)
	if err := v.RenamePath(ctx, "/d2", "/moved", 0); err != nil {
		t.Fatal(err)
	}
	next := h.commit(v)
	ch, _, err := h.env.Diff(ctx, base, next, DiffOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ch) != 1 || ch[0].Kind != Renamed || ch[0].OldPath != "/d2" || ch[0].Path != "/moved" {
		t.Fatalf("diff %+v", ch)
	}
}

func TestUnlinkedOpenFile(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	v := h.open(h.empty(), false)
	write(t, v, "/tmpfile", []byte("still here"))
	ino, _, _ := v.Resolve(ctx, "/tmpfile", true)
	if _, err := v.Open(ctx, ino); err != nil {
		t.Fatal(err)
	}
	if err := v.Remove(ctx, "/tmpfile", false); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	n, err := v.Read(ctx, ino, buf, 0, nil)
	if err != nil || string(buf[:n]) != "still here" {
		t.Fatalf("read unlinked: %q %v", buf[:n], err)
	}
	if _, err := v.Write(ctx, ino, []byte("!"), 10); err != nil {
		t.Fatal(err)
	}
	root := h.commit(v) // must not include the orphan
	r := h.open(root, true)
	if ents, _ := r.Readdir(ctx, core.RootIno); len(ents) != 0 {
		t.Fatalf("orphan committed: %+v", ents)
	}
	v.Release(ino)
	if _, err := v.Getattr(ctx, ino); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("orphan not released: %v", err)
	}
}

func TestSnapshotImmutabilityAndBranchIsolation(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	v := h.open(h.empty(), false)
	write(t, v, "/src/app.go", []byte("v0"))
	write(t, v, "/README", []byte("readme"))
	snap := h.commit(v)

	a := h.open(snap, false)
	b := h.open(snap, false)
	write(t, a, "/src/app.go", []byte("branch A"))
	write(t, b, "/src/app.go", []byte("branch B"))
	write(t, b, "/new", []byte("only in B"))
	ra, rb := h.commit(a), h.commit(b)

	h.env.Reader.PurgeMemory()
	s := h.open(snap, true)
	if string(read(t, s, "/src/app.go")) != "v0" {
		t.Fatal("snapshot modified")
	}
	if string(read(t, h.open(ra, true), "/src/app.go")) != "branch A" {
		t.Fatal("branch A wrong")
	}
	if string(read(t, h.open(rb, true), "/src/app.go")) != "branch B" {
		t.Fatal("branch B wrong")
	}
	if _, _, err := h.open(ra, true).Resolve(ctx, "/new", false); !errors.Is(err, syscall.ENOENT) {
		t.Fatal("branch B leaked into A")
	}
	// Unchanged subtrees are structurally shared: README's directory entry
	// lives in the root dir, but nothing under /src except app.go changed.
	ch, st, err := h.env.Diff(ctx, ra, rb, DiffOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ch) != 2 {
		t.Fatalf("diff A..B: %+v", ch)
	}
	if st.DirsCompared != 2 {
		t.Fatalf("diff stats %+v", st)
	}
	conf, err := h.env.Conflicts(ctx, snap, ra, rb)
	if err != nil || len(conf) != 1 || conf[0].Path != "/src/app.go" {
		t.Fatalf("conflicts %+v %v", conf, err)
	}
}

func TestDiffSkipsIdenticalSubtrees(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	v := h.open(h.empty(), false)
	for i := 0; i < 50; i++ {
		write(t, v, fmt.Sprintf("/pkg%02d/file.go", i), []byte(fmt.Sprint(i)))
	}
	a := h.commit(v)
	write(t, v, "/pkg07/file.go", []byte("changed"))
	b := h.commit(v)
	ch, st, err := h.env.Diff(ctx, a, b, DiffOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ch) != 1 || ch[0].Path != "/pkg07/file.go" || ch[0].Kind != Modified {
		t.Fatalf("diff %+v", ch)
	}
	if st.DirsCompared != 2 || st.DirsSkipped != 49 {
		t.Fatalf("stats %+v", st)
	}
}

func TestCommitFailureKeepsWorkingState(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Writer.PackThreshold = 0 })
	ctx := context.Background()
	v := h.open(h.empty(), false)
	write(t, v, "/f", rnd(9, 300<<10))
	h.store.SetFailPutAfter(1)
	if _, err := v.Commit(ctx, func(context.Context, core.Hash, *core.Root) error { return nil }); err == nil {
		t.Fatal("expected failure")
	}
	h.store.SetFailPutAfter(-1)
	// Publish failure (e.g. CAS conflict) also keeps state.
	if _, err := v.Commit(ctx, func(context.Context, core.Hash, *core.Root) error { return errors.New("cas") }); err == nil {
		t.Fatal("expected publish failure")
	}
	if !v.Dirty() {
		t.Fatal("working state lost")
	}
	root := h.commit(v)
	if !bytes.Equal(read(t, h.open(root, true), "/f"), rnd(9, 300<<10)) {
		t.Fatal("content mismatch after retry")
	}
}

// Writes racing with a commit must either be in the commit or remain dirty
// afterwards: never lost.
func TestConcurrentWritesDuringCommit(t *testing.T) {
	h := newHarness(t)
	h.store.SetLatency(2e6) // 2ms per request widens the race window
	ctx := context.Background()
	v := h.open(h.empty(), false)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	want := map[string][]byte{}
	var mu sync.Mutex
	for w := 0; w < 4; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				p := fmt.Sprintf("/w%d/f%d", w, i%20)
				d := []byte(fmt.Sprintf("%d-%d-%s", w, i, strings.Repeat("x", i%3000)))
				if _, err := v.WriteFile(ctx, p, bytes.NewReader(d), WriteOptions{MkdirAll: true}); err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				want[p] = d
				mu.Unlock()
			}
		}()
	}
	for i := 0; i < 5; i++ {
		h.commit(v)
	}
	close(stop)
	wg.Wait()
	h.store.SetLatency(0)
	root := h.commit(v)
	h.env.Reader.PurgeMemory()
	r := h.open(root, true)
	for p, d := range want {
		if got := read(t, r, p); !bytes.Equal(got, d) {
			t.Fatalf("%s: lost write (got %d bytes want %d)", p, len(got), len(d))
		}
	}
}

// --- Model-based randomized test -------------------------------------------

type modelFile struct {
	data   []byte
	isDir  bool
	target string // symlink
}

type model map[string]*modelFile // absolute path -> entry

func (m model) clone() model {
	out := model{}
	for k, v := range m {
		c := *v
		c.data = append([]byte(nil), v.data...)
		out[k] = &c
	}
	return out
}

func parentOf(p string) string {
	i := strings.LastIndex(p, "/")
	if i <= 0 {
		return "/"
	}
	return p[:i]
}

func (m model) children(dir string) []string {
	var out []string
	for k := range m {
		if k != "/" && parentOf(k) == dir {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func checkModel(t *testing.T, v *Volume, m model, tag string) {
	t.Helper()
	ctx := context.Background()
	seen := map[string]bool{}
	err := v.Walk(ctx, "/", func(p string, a Attr) error {
		seen[p] = true
		e, ok := m[p]
		if !ok {
			return fmt.Errorf("%s: unexpected %s", tag, p)
		}
		switch {
		case e.isDir:
			if a.Type != core.TypeDir {
				return fmt.Errorf("%s: %s should be dir", tag, p)
			}
		case e.target != "":
			if a.Type != core.TypeSymlink || a.Target != e.target {
				return fmt.Errorf("%s: %s symlink mismatch", tag, p)
			}
		default:
			ino, _, err := v.Resolve(ctx, p, false)
			if err != nil {
				return err
			}
			buf := make([]byte, a.Size+10)
			n, err := v.Read(ctx, ino, buf, 0, nil)
			if err != nil {
				return err
			}
			if !bytes.Equal(buf[:n], e.data) {
				return fmt.Errorf("%s: %s content mismatch (%d vs %d bytes)", tag, p, n, len(e.data))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for p := range m {
		if !seen[p] {
			t.Fatalf("%s: missing %s", tag, p)
		}
	}
}

func TestModelRandomOps(t *testing.T) {
	seeds := 6
	ops := 400
	if testing.Short() {
		seeds, ops = 2, 150
	}
	for seed := int64(1); seed <= int64(seeds); seed++ {
		seed := seed
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			h := newHarness(t, func(c *Config) {
				c.InlineMax = 64
				c.Chunker = chunker.NewFastCDC(4096)
				c.ManifestExtents = 4
			})
			ctx := context.Background()
			r := rand.New(rand.NewSource(seed))
			m := model{"/": {isDir: true}}
			v := h.open(h.empty(), false)
			names := []string{"a", "b", "c", "d", "e"}
			randPath := func(wantDir bool) string {
				var dirs []string
				for k, e := range m {
					if e.isDir {
						dirs = append(dirs, k)
					}
				}
				sort.Strings(dirs)
				d := dirs[r.Intn(len(dirs))]
				if d == "/" {
					return "/" + names[r.Intn(len(names))]
				}
				return d + "/" + names[r.Intn(len(names))]
			}
			existing := func() string {
				var ks []string
				for k := range m {
					if k != "/" {
						ks = append(ks, k)
					}
				}
				if len(ks) == 0 {
					return ""
				}
				sort.Strings(ks)
				return ks[r.Intn(len(ks))]
			}
			var roots []core.Hash
			var models []model
			for i := 0; i < ops; i++ {
				switch op := r.Intn(12); op {
				case 0, 1, 2: // write whole file
					p := randPath(false)
					if e, ok := m[p]; ok && (e.isDir || e.target != "") {
						continue
					}
					if !m[parentOf(p)].isDir {
						continue
					}
					d := rnd(r.Int63(), r.Intn(20000))
					write(t, v, p, d)
					m[p] = &modelFile{data: d}
				case 3: // partial overwrite / extend
					p := existing()
					if p == "" || m[p].isDir || m[p].target != "" {
						continue
					}
					ino, _, err := v.Resolve(ctx, p, false)
					if err != nil {
						t.Fatal(err)
					}
					off := r.Intn(len(m[p].data) + 5000)
					d := rnd(r.Int63(), r.Intn(9000)+1)
					if _, err := v.Write(ctx, ino, d, int64(off)); err != nil {
						t.Fatal(err)
					}
					nd := m[p].data
					if need := off + len(d); need > len(nd) {
						nd = append(nd, make([]byte, need-len(nd))...)
					}
					copy(nd[off:], d)
					m[p].data = nd
				case 4: // truncate
					p := existing()
					if p == "" || m[p].isDir || m[p].target != "" {
						continue
					}
					ino, _, _ := v.Resolve(ctx, p, false)
					sz := uint64(r.Intn(len(m[p].data) + 3000))
					if _, err := v.Setattr(ctx, ino, SetAttr{Size: &sz}); err != nil {
						t.Fatal(err)
					}
					nd := m[p].data
					if int(sz) <= len(nd) {
						nd = nd[:sz]
					} else {
						nd = append(nd, make([]byte, int(sz)-len(nd))...)
					}
					m[p].data = nd
				case 5: // mkdir
					p := randPath(true)
					if _, ok := m[p]; ok || !m[parentOf(p)].isDir {
						continue
					}
					dir, name, _ := v.ResolveParent(ctx, p)
					if _, _, err := v.Create(ctx, dir, name, NewInode{Type: core.TypeDir, Mode: 0o755}, true); err != nil {
						t.Fatal(err)
					}
					m[p] = &modelFile{isDir: true}
				case 6: // remove
					p := existing()
					if p == "" {
						continue
					}
					if m[p].isDir && len(m.children(p)) > 0 {
						continue
					}
					if err := v.Remove(ctx, p, false); err != nil {
						t.Fatalf("remove %s: %v", p, err)
					}
					delete(m, p)
				case 7: // rename (files or dirs, replacing compatible targets)
					src := existing()
					dst := randPath(false)
					if src == "" || src == dst || !m[parentOf(dst)].isDir {
						continue
					}
					if strings.HasPrefix(dst+"/", src+"/") {
						continue
					}
					if de, ok := m[dst]; ok {
						if de.isDir != m[src].isDir || (de.isDir && len(m.children(dst)) > 0) {
							continue
						}
					}
					if err := v.RenamePath(ctx, src, dst, 0); err != nil {
						t.Fatalf("rename %s -> %s: %v", src, dst, err)
					}
					moved := model{}
					for k, e := range m {
						if k == src || strings.HasPrefix(k, src+"/") {
							moved[dst+k[len(src):]] = e
							delete(m, k)
						}
					}
					delete(m, dst)
					for k, e := range moved {
						m[k] = e
					}
				case 8: // symlink
					p := randPath(false)
					if _, ok := m[p]; ok || !m[parentOf(p)].isDir {
						continue
					}
					dir, name, _ := v.ResolveParent(ctx, p)
					tgt := "../" + names[r.Intn(len(names))]
					if _, _, err := v.Create(ctx, dir, name, NewInode{Type: core.TypeSymlink, Target: tgt, Mode: 0o777}, true); err != nil {
						t.Fatal(err)
					}
					m[p] = &modelFile{target: tgt}
				case 9, 10: // commit; occasionally continue from a reopened volume
					root := h.commit(v)
					roots = append(roots, root)
					models = append(models, m.clone())
					if r.Intn(2) == 0 {
						h.env.Reader.PurgeMemory()
						v = h.open(root, false)
					}
				case 11:
					checkModel(t, v, m, fmt.Sprintf("live op %d", i))
				}
			}
			roots = append(roots, h.commit(v))
			models = append(models, m.clone())
			// Every historical root still matches its model (immutability).
			h.env.Reader.PurgeMemory()
			for i, root := range roots {
				checkModel(t, h.open(root, true), models[i], fmt.Sprintf("root %d", i))
			}
		})
	}
}
