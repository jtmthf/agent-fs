// Command afs-bench runs agent-workload and storage-layout benchmarks
// against a live agentfs server through the Go SDK. Every number it
// prints is measured; results are JSON lines.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/pkg/client"
	pb "agentfs/pkg/protocol/agentfs/v1"
)

var (
	server   = flag.String("server", envOr("AFS_SERVER", "http://localhost:7070"), "server")
	token    = flag.String("token", envOr("AFS_TOKEN", "dev-admin-token"), "token")
	cacheDir = flag.String("cache-dir", envOr("AFS_CACHE_DIR", os.TempDir()+"/afs-bench-cache"), "cache dir")
	out      = flag.String("out", "", "append JSON results to this file")
	label    = flag.String("label", "default", "label recorded with results")
	scale    = flag.Float64("scale", 1, "dataset scale factor")
)

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

var c *client.Client
var runID = time.Now().Format("20060102-150405")

func emit(bench string, fields map[string]any) {
	fields["bench"] = bench
	fields["label"] = *label
	fields["run"] = runID
	b, _ := json.Marshal(fields)
	fmt.Println(string(b))
	if *out != "" {
		f, err := os.OpenFile(*out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err == nil {
			f.Write(append(b, '\n'))
			f.Close()
		}
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}

func createFS(ctx context.Context, name string, cfg *pb.FSConfig) {
	_, err := c.FS.CreateFilesystem(ctx, connect.NewRequest(&pb.CreateFilesystemRequest{Name: name, Config: cfg}))
	must(err)
}

func open(ctx context.Context, fs, ref string, mode client.Mode) *client.Session {
	os.RemoveAll(*cacheDir) // every session starts cold
	s, _, err := c.Open(ctx, client.SessionOptions{Filesystem: fs, Ref: ref, Mode: mode, CacheDir: *cacheDir, ClientKind: "bench"})
	must(err)
	return s
}

func pct(xs []time.Duration, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), xs...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	i := int(float64(len(s)-1) * p)
	return s[i].Seconds() * 1000
}

// ---------------------------------------------------------------- datasets

type file struct {
	path string
	data []byte
}

// sourceTree generates a deterministic source-code-like tree: many small,
// compressible, partly duplicated text files (like a repo + node_modules).
func sourceTree(seed int64, nFiles int) []file {
	r := rand.New(rand.NewSource(seed))
	words := strings.Fields("func return if else for range import package const var type struct interface map string int error nil true false export default function async await class extends this new module require")
	var common [][]byte
	for i := 0; i < 50; i++ { // shared boilerplate (licences, configs)
		common = append(common, genText(r, words, 2000+r.Intn(6000)))
	}
	files := make([]file, 0, nFiles)
	for i := 0; i < nFiles; i++ {
		dir := fmt.Sprintf("/src/pkg%03d/sub%02d", i%200, (i/200)%10)
		var data []byte
		if r.Intn(10) == 0 {
			data = common[r.Intn(len(common))]
		} else {
			data = genText(r, words, 200+int(r.ExpFloat64()*4000))
		}
		files = append(files, file{path.Join(dir, fmt.Sprintf("f%05d.ts", i)), data})
	}
	return files
}

func genText(r *rand.Rand, words []string, n int) []byte {
	var b bytes.Buffer
	for b.Len() < n {
		b.WriteString(words[r.Intn(len(words))])
		if r.Intn(8) == 0 {
			b.WriteString("\n\t")
		} else {
			b.WriteByte(' ')
		}
	}
	return b.Bytes()
}

func randBytes(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func writeAll(ctx context.Context, v *engine.Volume, files []file) {
	var wg sync.WaitGroup
	ch := make(chan file)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for f := range ch {
				_, err := v.WriteFile(ctx, f.path, bytes.NewReader(f.data), engine.WriteOptions{MkdirAll: true})
				must(err)
			}
		}()
	}
	for _, f := range files {
		ch <- f
	}
	close(ch)
	wg.Wait()
}

func readAll(ctx context.Context, v *engine.Volume, root string) (int64, int) {
	var total int64
	var n int
	var mu sync.Mutex
	var wg sync.WaitGroup
	ch := make(chan engine.Attr, 64)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 1<<20)
			for a := range ch {
				var ra engine.ReadAhead
				for off := int64(0); off < int64(a.Size); {
					k, err := v.Read(ctx, a.Ino, buf, off, &ra)
					must(err)
					if k == 0 {
						break
					}
					off += int64(k)
				}
				mu.Lock()
				total += int64(a.Size)
				n++
				mu.Unlock()
			}
		}()
	}
	must(v.Walk(ctx, root, func(p string, a engine.Attr) error {
		if a.Type == core.TypeReg {
			ch <- a
		}
		return nil
	}))
	close(ch)
	wg.Wait()
	return total, n
}

// ---------------------------------------------------------------- benches

// chunking compares chunking/packing/compression configurations on the
// same two-version dataset: commit cost, incremental storage after edits,
// and cold full-read cost (requests and time).
func benchChunking(ctx context.Context) {
	nSmall := int(5000 * *scale)
	bigSize := int(128 << 20 * *scale)
	// Each configuration gets its own data with the same shape (different
	// seeds). Dedup is per tenant and object hashes cover logical bytes, so
	// identical data would let later configurations reuse objects uploaded
	// by earlier ones and under-report what they store.
	dataset := func(seed int64) (src, src2 []file, big, big2 []byte, logical int64) {
		src = sourceTree(seed, nSmall)
		big = randBytes(seed+1, bigSize)
		// v2: insert 100 bytes in the middle of the big file, edit 1% of small files.
		big2 = append(append(append([]byte{}, big[:bigSize/2]...), randBytes(seed+2, 100)...), big[bigSize/2:]...)
		src2 = append([]file(nil), src...)
		r := rand.New(rand.NewSource(seed + 3))
		for i := 0; i < nSmall/100; i++ {
			k := r.Intn(len(src2))
			src2[k] = file{src2[k].path, append(append([]byte{}, src2[k].data...), []byte("\n// edited\n")...)}
		}
		logical = int64(bigSize)
		for _, f := range src {
			logical += int64(len(f.data))
		}
		return
	}
	type cfg struct {
		name string
		c    *pb.FSConfig
	}
	f := false
	cfgs := []cfg{
		{"fixed-1M", &pb.FSConfig{Chunker: "fixed:1M"}},
		{"fixed-4M", &pb.FSConfig{Chunker: "fixed:4M"}},
		{"fastcdc-256K", &pb.FSConfig{Chunker: "fastcdc:256K"}},
		{"fastcdc-1M", &pb.FSConfig{Chunker: "fastcdc:1M"}},
		{"fastcdc-4M", &pb.FSConfig{Chunker: "fastcdc:4M"}},
		{"fastcdc-1M-nopack", &pb.FSConfig{Chunker: "fastcdc:1M", PackThreshold: -1}},
		{"fastcdc-1M-nocompress", &pb.FSConfig{Chunker: "fastcdc:1M", Compress: &f}},
		{"fastcdc-1M-noinline", &pb.FSConfig{Chunker: "fastcdc:1M", InlineMax: -1}},
	}
	for ci, cf := range cfgs {
		src, src2, big, big2, logical := dataset(int64(5000 + 10*ci))
		name := fmt.Sprintf("chunk-%s-%s", cf.name, runID)
		createFS(ctx, name, cf.c)
		s := open(ctx, name, "main", client.Checkpointed)
		t := time.Now()
		writeAll(ctx, s.Volume, src)
		_, err := s.Volume.WriteFile(ctx, "/data/big.bin", bytes.NewReader(big), engine.WriteOptions{MkdirAll: true})
		must(err)
		wt := time.Since(t)
		_, r1, err := s.Checkpoint(ctx, "v1", "")
		must(err)
		t = time.Now()
		writeAll(ctx, s.Volume, src2)
		_, err = s.Volume.WriteFile(ctx, "/data/big.bin", bytes.NewReader(big2), engine.WriteOptions{})
		must(err)
		_, r2, err := s.Checkpoint(ctx, "v2", "")
		must(err)
		v2t := time.Since(t)
		up := s.Remote.Stats()
		s.Close(ctx, true)

		cold := open(ctx, name, "v2", client.Immutable)
		t = time.Now()
		bytesRead, nf := readAll(ctx, cold.Volume, "/")
		rt := time.Since(t)
		tr := cold.Remote.Stats()
		cold.Close(ctx, true)
		emit("chunking", map[string]any{"config": cf.name, "logical_bytes": logical, "files": nf + 0,
			"v1_write_s": wt.Seconds(), "v1_commit_s": r1.Total.Seconds(), "v1_objects": r1.Objects.Objects, "v1_packs": r1.Objects.Packs,
			"v1_puts": r1.Objects.Puts, "v1_stored_bytes": r1.Objects.StoredBytes,
			"v2_edit_commit_s": v2t.Seconds(), "v2_new_objects": r2.Objects.Objects, "v2_new_stored_bytes": r2.Objects.StoredBytes,
			"v2_dedup_hits": r2.Objects.DedupHits, "v2_dedup_bytes": r2.Objects.DedupBytes, "upload_requests": up.Uploads,
			"cold_read_s": rt.Seconds(), "cold_read_bytes": bytesRead, "cold_fetch_requests": tr.Fetches, "cold_fetched_bytes": tr.FetchedBytes,
			"cold_read_mib_s": float64(bytesRead) / rt.Seconds() / (1 << 20)})
	}
}

// branches measures O(1) branch creation at scale and concurrent writers on
// many branches.
func benchBranches(ctx context.Context) {
	n := int(500 * *scale)
	name := "branches-" + runID
	createFS(ctx, name, nil)
	s := open(ctx, name, "main", client.Checkpointed)
	writeAll(ctx, s.Volume, sourceTree(5, int(20000**scale)))
	_, base, err := s.Checkpoint(ctx, "base", "")
	must(err)
	s.Close(ctx, true)
	before := usage(ctx)
	var lat []time.Duration
	t0 := time.Now()
	for i := 0; i < n; i++ {
		t := time.Now()
		_, err := c.FS.CreateBranch(ctx, connect.NewRequest(&pb.CreateBranchRequest{Filesystem: name, Name: fmt.Sprintf("agent-%04d", i), From: "base"}))
		must(err)
		lat = append(lat, time.Since(t))
	}
	total := time.Since(t0)
	after := usage(ctx)
	emit("branch_create", map[string]any{"branches": n, "tree_files": base.Files, "total_s": total.Seconds(), "p50_ms": pct(lat, .5), "p99_ms": pct(lat, .99),
		"physical_bytes_delta": after["physical_bytes"].(float64) - before["physical_bytes"].(float64)})

	// Concurrent agents: K sessions on K branches, each edits a few files
	// and checkpoints, in parallel.
	for _, k := range []int{1, 8, 32} {
		var wg sync.WaitGroup
		var mu sync.Mutex
		var lats []time.Duration
		var opens []time.Duration
		t := time.Now()
		for i := 0; i < k; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				br := fmt.Sprintf("agent-%04d", i)
				dir := fmt.Sprintf("%s/agent-%d", *cacheDir, i)
				os.RemoveAll(dir)
				ot := time.Now()
				sess, _, err := c.Open(ctx, client.SessionOptions{Filesystem: name, Ref: br, CacheDir: dir})
				must(err)
				ol := time.Since(ot)
				for f := 0; f < 5; f++ {
					_, err := sess.Volume.WriteFile(ctx, fmt.Sprintf("/agent/out-%d.txt", f), strings.NewReader(fmt.Sprintf("agent %d turn output %d\n", i, f)), engine.WriteOptions{MkdirAll: true})
					must(err)
				}
				ct := time.Now()
				_, _, err = sess.Checkpoint(ctx, "", "turn")
				must(err)
				cl := time.Since(ct)
				sess.Close(ctx, true)
				mu.Lock()
				lats = append(lats, cl)
				opens = append(opens, ol)
				mu.Unlock()
			}(i)
		}
		wg.Wait()
		emit("concurrent_agents", map[string]any{"agents": k, "wall_s": time.Since(t).Seconds(), "open_p50_ms": pct(opens, .5), "open_p99_ms": pct(opens, .99),
			"checkpoint_p50_ms": pct(lats, .5), "checkpoint_p99_ms": pct(lats, .99)})
	}
}

// turns: an agent loop that edits a few files per turn and checkpoints.
func benchTurns(ctx context.Context) {
	name := "turns-" + runID
	createFS(ctx, name, nil)
	s := open(ctx, name, "main", client.Checkpointed)
	defer s.Close(ctx, true)
	src := sourceTree(6, int(20000**scale))
	writeAll(ctx, s.Volume, src)
	_, _, err := s.Checkpoint(ctx, "base", "")
	must(err)
	r := rand.New(rand.NewSource(7))
	var lat []time.Duration
	var objs, stored int64
	for turn := 0; turn < 50; turn++ {
		for k := 0; k < 1+r.Intn(5); k++ {
			f := src[r.Intn(len(src))]
			_, err := s.Volume.WriteFile(ctx, f.path, bytes.NewReader(append(append([]byte{}, f.data...), fmt.Sprintf("\n// turn %d\n", turn)...)), engine.WriteOptions{})
			must(err)
		}
		t := time.Now()
		_, res, err := s.Checkpoint(ctx, "", fmt.Sprintf("turn %d", turn))
		must(err)
		lat = append(lat, time.Since(t))
		objs += int64(res.Objects.Objects)
		stored += res.Objects.StoredBytes
	}
	emit("checkpoint_per_turn", map[string]any{"tree_files": len(src), "turns": 50, "p50_ms": pct(lat, .5), "p95_ms": pct(lat, .95), "max_ms": pct(lat, 1),
		"objects_per_turn": float64(objs) / 50, "stored_bytes_per_turn": float64(stored) / 50})
}

// hydration: a large snapshot is attached cold and only a fraction is read.
func benchHydration(ctx context.Context) {
	name := "hydrate-" + runID
	nBig := int(1024 * *scale)
	createFS(ctx, name, nil)
	s := open(ctx, name, "main", client.Checkpointed)
	// Blobs are generated as they are written and only their paths are kept:
	// holding 1 GiB of blob data (plus GC headroom) got afs-bench OOM-killed
	// in the 8 GiB VM.
	var big []file
	for i := 0; i < nBig; i += 64 {
		var batch []file
		for j := i; j < min(i+64, nBig); j++ {
			batch = append(batch, file{fmt.Sprintf("/datasets/shard%02d/blob%04d.bin", j%32, j), randBytes(int64(100+j), 1<<20)})
		}
		writeAll(ctx, s.Volume, batch)
		for _, f := range batch {
			big = append(big, file{path: f.path})
		}
	}
	writeAll(ctx, s.Volume, sourceTree(8, int(20000**scale)))
	_, res, err := s.Checkpoint(ctx, "full", "")
	must(err)
	st := s.Volume.Stats()
	s.Close(ctx, true)
	emit("hydration_setup", map[string]any{"logical_bytes": st.LogicalBytes, "files": st.Files, "commit_s": res.Total.Seconds()})

	t := time.Now()
	m := open(ctx, name, "full", client.Immutable)
	emit("hydration", map[string]any{"case": "attach", "seconds": time.Since(t).Seconds(), "fetched_bytes": m.Remote.Stats().FetchedBytes, "fetches": m.Remote.Stats().Fetches, "logical_bytes": st.LogicalBytes})
	m.Close(ctx, true)

	m = open(ctx, name, "full", client.Immutable)
	t = time.Now()
	var nDirs int
	must(m.Volume.Walk(ctx, "/", func(p string, a engine.Attr) error {
		if a.Type == core.TypeDir {
			nDirs++
		}
		return nil
	}))
	emit("hydration", map[string]any{"case": "metadata_walk", "seconds": time.Since(t).Seconds(), "fetched_bytes": m.Remote.Stats().FetchedBytes, "fetches": m.Remote.Stats().Fetches, "logical_bytes": st.LogicalBytes, "dirs": nDirs})
	m.Close(ctx, true)

	for _, frac := range []float64{0.001, 0.01, 0.1} {
		k := max(1, int(float64(nBig)*frac))
		m := open(ctx, name, "full", client.Immutable)
		r := rand.New(rand.NewSource(9))
		t := time.Now()
		var needed int64
		buf := make([]byte, 1<<20)
		for i := 0; i < k; i++ {
			f := big[r.Intn(len(big))]
			ino, a, err := m.Volume.Resolve(ctx, f.path, true)
			must(err)
			_, err = m.Volume.Open(ctx, ino)
			must(err)
			var ra engine.ReadAhead
			for off := int64(0); off < int64(a.Size); {
				n, err := m.Volume.Read(ctx, ino, buf, off, &ra)
				must(err)
				if n == 0 {
					break
				}
				off += int64(n)
			}
			m.Volume.Release(ino)
			needed += int64(a.Size)
		}
		tr := m.Remote.Stats()
		emit("hydration", map[string]any{"case": fmt.Sprintf("read_%.1f%%", frac*100), "files_read": k, "seconds": time.Since(t).Seconds(),
			"needed_bytes": needed, "fetched_bytes": tr.FetchedBytes, "fetches": tr.Fetches, "logical_bytes": st.LogicalBytes,
			"fetched_fraction": float64(tr.FetchedBytes) / float64(st.LogicalBytes), "amplification": float64(tr.FetchedBytes) / float64(needed)})
		m.Close(ctx, true)
	}
}

// metascale: commit, attach and diff cost as the tree grows.
func benchMetaScale(ctx context.Context) {
	for _, n := range []int{1000, 10000, 100000} {
		n = int(float64(n) * *scale)
		name := fmt.Sprintf("meta-%d-%s", n, runID)
		createFS(ctx, name, nil)
		s := open(ctx, name, "main", client.Checkpointed)
		src := sourceTree(int64(n), n)
		t := time.Now()
		writeAll(ctx, s.Volume, src)
		wt := time.Since(t)
		_, r1, err := s.Checkpoint(ctx, "v1", "")
		must(err)
		for i := 0; i < 10; i++ {
			f := src[(i*7919)%len(src)]
			_, err := s.Volume.WriteFile(ctx, f.path, strings.NewReader("changed"), engine.WriteOptions{})
			must(err)
		}
		_, r2, err := s.Checkpoint(ctx, "v2", "")
		must(err)
		s.Close(ctx, true)
		t = time.Now()
		d, err := c.FS.Diff(ctx, connect.NewRequest(&pb.DiffRequest{Filesystem: name, RefA: "v1", RefB: "v2"}))
		must(err)
		dt := time.Since(t)
		t = time.Now()
		m := open(ctx, name, "v2", client.Immutable)
		at := time.Since(t)
		m.Close(ctx, true)
		t = time.Now()
		_, err = c.FS.CreateSnapshot(ctx, connect.NewRequest(&pb.CreateSnapshotRequest{Filesystem: name, Name: "snap"}))
		must(err)
		snapT := time.Since(t)
		emit("meta_scale", map[string]any{"files": n, "write_s": wt.Seconds(), "commit_s": r1.Total.Seconds(), "commit_dirs": r1.Dirs,
			"edit10_commit_s": r2.Total.Seconds(), "edit10_dirs_written": r2.Dirs, "edit10_objects": r2.Objects.Objects,
			"diff_s": dt.Seconds(), "diff_changes": len(d.Msg.Changes), "diff_dirs_compared": d.Msg.DirsCompared, "diff_dirs_skipped": d.Msg.DirsSkipped,
			"attach_s": at.Seconds(), "snapshot_s": snapT.Seconds()})
	}
}

func usage(ctx context.Context) map[string]any {
	r, err := c.FS.Usage(ctx, connect.NewRequest(&pb.UsageRequest{}))
	must(err)
	var m map[string]any
	json.Unmarshal([]byte(r.Msg.UsageJson), &m)
	return m
}

func main() {
	flag.Parse()
	c = client.New(*server, *token)
	ctx := context.Background()
	benches := map[string]func(context.Context){"chunking": benchChunking, "branches": benchBranches, "turns": benchTurns, "hydration": benchHydration, "metascale": benchMetaScale}
	names := flag.Args()
	if len(names) == 0 {
		names = []string{"turns", "branches", "hydration", "metascale", "chunking"}
	}
	for _, n := range names {
		fn, ok := benches[n]
		if !ok {
			must(fmt.Errorf("unknown bench %q", n))
		}
		t := time.Now()
		fmt.Fprintf(os.Stderr, "== %s\n", n)
		fn(ctx)
		fmt.Fprintf(os.Stderr, "== %s done in %s\n", n, time.Since(t).Round(time.Second))
	}
}
