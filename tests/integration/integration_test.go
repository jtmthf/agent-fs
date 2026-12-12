package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"

	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/internal/gc"
	"agentfs/internal/objects"
	"agentfs/pkg/client"
	pb "agentfs/pkg/protocol/agentfs/v1"
)

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func (e *env) createFS(ctx context.Context, name string) *pb.Filesystem {
	r, err := e.c.FS.CreateFilesystem(ctx, connect.NewRequest(&pb.CreateFilesystemRequest{Name: name}))
	if err != nil {
		e.t.Fatal(err)
	}
	return r.Msg.Filesystem
}

func (e *env) open(ctx context.Context, fs, ref string, mode client.Mode) *client.Session {
	s, _, err := e.c.Open(ctx, client.SessionOptions{Filesystem: fs, Ref: ref, Mode: mode, CacheDir: e.t.TempDir()})
	if err != nil {
		e.t.Fatalf("open %s@%s: %v", fs, ref, err)
	}
	return s
}

func swrite(t *testing.T, s *client.Session, p, data string) {
	t.Helper()
	if _, err := s.Volume.WriteFile(context.Background(), p, strings.NewReader(data), engine.WriteOptions{MkdirAll: true}); err != nil {
		t.Fatal(err)
	}
}

func sread(t *testing.T, s *client.Session, p string) string {
	t.Helper()
	b, err := s.Volume.ReadFile(context.Background(), p, 0)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return string(b)
}

func (e *env) apiRead(ctx context.Context, fs, ref, p string) (string, error) {
	b, _, err := e.c.ReadFile(ctx, fs, ref, p, 0, 0)
	return string(b), err
}

func (e *env) branch(ctx context.Context, fs, name, from string) {
	if _, err := e.c.FS.CreateBranch(ctx, connect.NewRequest(&pb.CreateBranchRequest{Filesystem: fs, Name: name, From: from})); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) snapshot(ctx context.Context, fs, branch, name string) *pb.Snapshot {
	r, err := e.c.FS.CreateSnapshot(ctx, connect.NewRequest(&pb.CreateSnapshotRequest{Filesystem: fs, Branch: branch, Name: name}))
	if err != nil {
		e.t.Fatal(err)
	}
	return r.Msg
}

func TestEndToEndBranchingWorkflow(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t)
	e.createFS(ctx, "workspace")

	// 1. Write through a checkpointed session (what a FUSE mount uses).
	s := e.open(ctx, "workspace", "main", client.Checkpointed)
	swrite(t, s, "/src/main.go", "package main // v0\n")
	swrite(t, s, "/README.md", "# workspace\n")
	if _, _, err := s.Checkpoint(ctx, "", "initial"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx, false); err != nil {
		t.Fatal(err)
	}
	base := e.snapshot(ctx, "workspace", "main", "baseline")

	// 2. Two branches from the snapshot, modified independently.
	e.branch(ctx, "workspace", "exp-a", "baseline")
	e.branch(ctx, "workspace", "exp-b", "snap:baseline")
	a := e.open(ctx, "workspace", "exp-a", client.Checkpointed)
	b := e.open(ctx, "workspace", "exp-b", client.Checkpointed)
	swrite(t, a, "/src/main.go", "package main // A\n")
	swrite(t, b, "/src/main.go", "package main // B\n")
	swrite(t, b, "/src/extra.go", "package main\n")
	if _, _, err := a.Checkpoint(ctx, "a1", ""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Checkpoint(ctx, "b1", ""); err != nil {
		t.Fatal(err)
	}

	// 3. Isolation: neither branch changed the snapshot or the other.
	for ref, want := range map[string]string{"baseline": "package main // v0\n", "exp-a": "package main // A\n", "exp-b": "package main // B\n", "main": "package main // v0\n"} {
		got, err := e.apiRead(ctx, "workspace", ref, "/src/main.go")
		if err != nil || got != want {
			t.Fatalf("%s: got %q err %v", ref, got, err)
		}
	}
	if _, err := e.apiRead(ctx, "workspace", "exp-a", "/src/extra.go"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("exp-b leaked into exp-a: %v", err)
	}

	// 4. Diff the competing branches.
	d, err := e.c.FS.Diff(ctx, connect.NewRequest(&pb.DiffRequest{Filesystem: "workspace", RefA: "exp-a", RefB: "exp-b"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Msg.Changes) != 2 {
		t.Fatalf("diff: %+v", d.Msg.Changes)
	}
	cf, err := e.c.FS.Conflicts(ctx, connect.NewRequest(&pb.ConflictsRequest{Filesystem: "workspace", Base: "baseline", Ours: "exp-a", Theirs: "exp-b"}))
	if err != nil || len(cf.Msg.Conflicts) != 1 || cf.Msg.Conflicts[0].Path != "/src/main.go" {
		t.Fatalf("conflicts %+v %v", cf, err)
	}

	// 5. Promote must fail while exp-a is leased? No: promote targets main.
	// Compare-and-swap: a stale expected head is rejected.
	_, err = e.c.FS.Promote(ctx, connect.NewRequest(&pb.PromoteRequest{Filesystem: "workspace", Source: "exp-a", Target: "main", ExpectedHead: "a1"}))
	if !errors.Is(err, client.ErrConflict) {
		t.Fatalf("promote with wrong expected head: %v", err)
	}
	if _, err := e.c.FS.Promote(ctx, connect.NewRequest(&pb.PromoteRequest{Filesystem: "workspace", Source: "exp-a", Target: "main", ExpectedHead: base.Name})); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.apiRead(ctx, "workspace", "main", "/src/main.go"); got != "package main // A\n" {
		t.Fatalf("promoted main: %q", got)
	}

	// 6. Restore main to the baseline.
	if _, err := e.c.FS.Restore(ctx, connect.NewRequest(&pb.RestoreRequest{Filesystem: "workspace", Branch: "main", Ref: "baseline"})); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.apiRead(ctx, "workspace", "main", "/src/main.go"); got != "package main // v0\n" {
		t.Fatalf("restored main: %q", got)
	}
	a.Close(ctx, false)
	b.Close(ctx, false)

	// 7. Clone shares objects (metadata-only).
	cl, err := e.c.FS.CloneFilesystem(ctx, connect.NewRequest(&pb.CloneFilesystemRequest{Source: "workspace", Ref: "exp-b", Name: "workspace-clone"}))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := e.apiRead(ctx, "workspace-clone", "", "/src/extra.go"); got != "package main\n" {
		t.Fatalf("clone content %q (%s)", got, cl.Msg.Filesystem.Id)
	}
}

func TestGatewayFileAPI(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t)
	e.createFS(ctx, "api")
	w := func(p, d string, gen *int64, ver *string) (*pb.MutationResult, error) {
		return e.c.WriteFile(ctx, &pb.WriteFileRequest{Filesystem: "api", Path: p, Data: []byte(d), MkdirAll: true, ExpectedGeneration: gen, ExpectedVersion: ver})
	}
	r1, err := w("/a/b/c.txt", "one", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Conditional writes.
	stale := r1.Generation - 1
	if _, err := w("/a/b/c.txt", "two", &stale, nil); !errors.Is(err, client.ErrConflict) {
		t.Fatalf("stale generation accepted: %v", err)
	}
	bad := "1.2"
	if _, err := w("/a/b/c.txt", "two", nil, &bad); !errors.Is(err, client.ErrConflict) {
		t.Fatalf("stale version accepted: %v", err)
	}
	if _, err := w("/a/b/c.txt", "two", &r1.Generation, &r1.File.Version); err != nil {
		t.Fatal(err)
	}
	none := ""
	if _, err := w("/a/b/c.txt", "three", nil, &none); !errors.Is(err, client.ErrConflict) {
		t.Fatalf("create-only write over existing file: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := w(fmt.Sprintf("/src/pkg%d/file%d.go", i%2, i), fmt.Sprintf("package p // TODO item %d\n", i), nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	g, err := e.c.Files.Glob(ctx, connect.NewRequest(&pb.GlobRequest{Filesystem: "api", Pattern: "/src/**/*.go"}))
	if err != nil || len(g.Msg.Entries) != 5 {
		t.Fatalf("glob: %v %v", g, err)
	}
	gr, err := e.c.Files.Grep(ctx, connect.NewRequest(&pb.GrepRequest{Filesystem: "api", Root: "/", Regex: "TODO item [13]"}))
	if err != nil || len(gr.Msg.Matches) != 2 {
		t.Fatalf("grep: %+v %v", gr, err)
	}
	sp, err := e.c.Files.SearchPaths(ctx, connect.NewRequest(&pb.SearchPathsRequest{Filesystem: "api", Root: "/", Regex: "pkg1/"}))
	if err != nil || len(sp.Msg.Entries) != 2 {
		t.Fatalf("search: %+v %v", sp, err)
	}
	if _, err := e.c.Files.Rename(ctx, connect.NewRequest(&pb.RenameRequest{Filesystem: "api", From: "/a", To: "/z"})); err != nil {
		t.Fatal(err)
	}
	if got, err := e.apiRead(ctx, "api", "", "/z/b/c.txt"); err != nil || got != "two" {
		t.Fatalf("after rename: %q %v", got, err)
	}
	// Path traversal cannot escape the filesystem.
	if got, err := e.apiRead(ctx, "api", "", "/../../../z/b/c.txt"); err != nil || got != "two" {
		t.Fatalf("traversal: %q %v", got, err)
	}
	if _, err := e.c.Files.Symlink(ctx, connect.NewRequest(&pb.SymlinkRequest{Filesystem: "api", Path: "/escape", Target: "/../../../../etc/passwd"})); err != nil {
		t.Fatal(err)
	}
	if _, err := e.apiRead(ctx, "api", "", "/escape"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("symlink escaped namespace: %v", err)
	}
	// Watch sees gateway writes.
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	st, err := e.c.Files.Watch(wctx, connect.NewRequest(&pb.WatchRequest{Filesystem: "api", Prefix: "/watched"}))
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		w("/watched/x", "x", nil, nil)
	}()
	got := map[string]bool{}
	for st.Receive() {
		got[st.Msg().Op+":"+st.Msg().Path] = true
		if got["create:/watched/x"] {
			break
		}
	}
	if !got["create:/watched/x"] {
		t.Fatalf("watch events: %v (%v)", got, st.Err())
	}
}

func TestLeaseFencingStaleWriter(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t)
	e.createFS(ctx, "fence")
	a := e.open(ctx, "fence", "main", client.Checkpointed)
	// A second writer is refused while A's lease is active.
	if _, _, err := e.c.Open(ctx, client.SessionOptions{Filesystem: "fence", Ref: "main", CacheDir: t.TempDir()}); !errors.Is(err, client.ErrLeaseHeld) {
		t.Fatalf("second writer: %v", err)
	}
	// Gateway writes are refused too.
	if _, err := e.c.WriteFile(ctx, &pb.WriteFileRequest{Filesystem: "fence", Path: "/x", Data: []byte("x")}); !errors.Is(err, client.ErrLeaseHeld) {
		t.Fatalf("gateway write during lease: %v", err)
	}
	swrite(t, a, "/a", "from A")
	// A "hangs" (no renewals): simulate by abandoning its background loop
	// but keeping the volume to attempt a late commit.
	a.Abandon()
	time.Sleep(3500 * time.Millisecond) // lease TTL 3s
	b := e.open(ctx, "fence", "main", client.Checkpointed)
	swrite(t, b, "/b", "from B")
	if _, _, err := b.Checkpoint(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	// A wakes up and tries to publish with its old token: fenced out.
	f, _ := e.svc.Meta.GetFilesystem(ctx, e.tenant, "fence")
	env, _ := e.svc.Env(e.tenant, f.Config)
	v, err := env.OpenVolume(ctx, core.Hash{}, false)
	_ = v
	_ = err
	_, perr := e.c.Sessions.Publish(ctx, connect.NewRequest(&pb.PublishRequest{FsId: f.ID, Branch: "main", Token: 1,
		Ticket: e.svc.CommitTicket(f.ID, "main"), Root: mustHead(t, e, ctx, "fence")}))
	if !errors.Is(perr, client.ErrStaleWriter) {
		t.Fatalf("stale writer publish: %v", perr)
	}
	b.Close(ctx, false)
	if got, _ := e.apiRead(ctx, "fence", "main", "/b"); got != "from B" {
		t.Fatalf("B's commit missing: %q", got)
	}
	if _, err := e.apiRead(ctx, "fence", "main", "/a"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("stale writer data visible: %v", err)
	}
}

func mustHead(t *testing.T, e *env, ctx context.Context, fs string) string {
	r, err := e.c.ResolveRef(ctx, fs, "main")
	if err != nil {
		t.Fatal(err)
	}
	return r.Root
}

func TestCrashRecoveryToLastCheckpoint(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t)
	e.createFS(ctx, "crash")
	s := e.open(ctx, "crash", "main", client.Checkpointed)
	swrite(t, s, "/committed", "safe")
	if _, _, err := s.Checkpoint(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	swrite(t, s, "/uncommitted", "lost")
	swrite(t, s, "/committed", "overwritten-but-uncommitted")
	s.Abandon() // client crash: no checkpoint, no lease release
	time.Sleep(3500 * time.Millisecond)
	r := e.open(ctx, "crash", "main", client.Checkpointed) // takes over after lease expiry
	if got := sread(t, r, "/committed"); got != "safe" {
		t.Fatalf("recovered content %q", got)
	}
	if _, _, err := r.Volume.Resolve(ctx, "/uncommitted", false); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("uncommitted data survived: %v", err)
	}
	r.Close(ctx, true)
}

func TestFailedUploadNeverPublishes(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t)
	e.createFS(ctx, "faults")
	s := e.open(ctx, "faults", "main", client.Checkpointed)
	defer s.Close(ctx, true)
	before := mustHead(t, e, ctx, "faults")
	swrite(t, s, "/big", strings.Repeat("x", 3<<20))
	e.store.SetDown(true)
	if _, _, err := s.Checkpoint(ctx, "", ""); err == nil {
		t.Fatal("checkpoint succeeded with object storage down")
	}
	e.store.SetDown(false)
	if after := mustHead(t, e, ctx, "faults"); after != before {
		t.Fatal("head moved despite failed upload")
	}
	if !s.Volume.Dirty() {
		t.Fatal("working state lost after failed checkpoint")
	}
	if _, _, err := s.Checkpoint(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.apiRead(ctx, "faults", "main", "/big"); len(got) != 3<<20 {
		t.Fatalf("retry content length %d", len(got))
	}
}

func TestDurableBarrierVisibility(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t)
	e.createFS(ctx, "durable")
	s := e.open(ctx, "durable", "main", client.Durable)
	defer s.Close(ctx, false)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			swrite(t, s, fmt.Sprintf("/f%d", i), fmt.Sprint(i))
			if err := s.Barrier(ctx); err != nil {
				t.Error(err)
			}
			// After the barrier another client must see the write.
			if got, err := e.apiRead(ctx, "durable", "main", fmt.Sprintf("/f%d", i)); err != nil || got != fmt.Sprint(i) {
				t.Errorf("f%d not visible after barrier: %q %v", i, got, err)
			}
		}()
	}
	wg.Wait()
	snaps, _ := e.c.FS.ListSnapshots(ctx, connect.NewRequest(&pb.ListSnapshotsRequest{Filesystem: "durable", All: true}))
	t.Logf("8 concurrent barriers -> %d commits (group commit)", len(snaps.Msg.Snapshots)-1)
}

func TestReadOnlyMountAndIntegrity(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t)
	e.createFS(ctx, "ro")
	e.c.WriteFile(ctx, &pb.WriteFileRequest{Filesystem: "ro", Path: "/f", Data: []byte("data")})
	s := e.open(ctx, "ro", "main", client.Immutable)
	defer s.Close(ctx, false)
	if _, err := s.Volume.WriteFile(ctx, "/f", strings.NewReader("x"), engine.WriteOptions{}); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("read-only write: %v", err)
	}
	// The server rejects objects whose bytes don't match their address.
	frame := core.Frame([]byte("real"), false)
	_, err := e.c.Sessions.PutObjects(ctx, connect.NewRequest(&pb.PutObjectsRequest{Objects: []*pb.PutObject{
		{Hash: core.Sum([]byte("forged")).Bytes(), Kind: uint32(objects.KindChunk), Size: 4, Data: frame}}}))
	if connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("forged object accepted: %v", err)
	}
}

func TestAuthorizationScopes(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t)
	a := e.createFS(ctx, "fs-a")
	e.createFS(ctx, "fs-b")
	ro := e.tokenFor("read", &a.Id)
	if _, err := ro.WriteFile(ctx, &pb.WriteFileRequest{Filesystem: "fs-a", Path: "/x", Data: []byte("x")}); !errors.Is(err, client.ErrForbidden) {
		t.Fatalf("read token wrote: %v", err)
	}
	if _, _, err := ro.ReadFile(ctx, "fs-b", "", "/", 0, 0); !errors.Is(err, client.ErrForbidden) {
		t.Fatalf("scoped token read other fs: %v", err)
	}
	if _, err := ro.FS.CloneFilesystem(ctx, connect.NewRequest(&pb.CloneFilesystemRequest{Source: "fs-a", Name: "steal"})); !errors.Is(err, client.ErrForbidden) {
		t.Fatalf("scoped token cloned: %v", err)
	}
	// Other tenants cannot see the filesystem at all.
	other := newEnv(t)
	if _, err := other.c.ResolveRef(ctx, "fs-a", ""); !errors.Is(err, client.ErrNotFound) {
		t.Fatalf("cross-tenant access: %v", err)
	}
}

// GC must never delete reachable objects, including when commits that
// reuse old objects run concurrently with collection.
func TestGarbageCollectionSafety(t *testing.T) {
	e := newEnv(t)
	ctx := ctxT(t)
	e.createFS(ctx, "gcfs")
	s := e.open(ctx, "gcfs", "main", client.Checkpointed)
	for i := 0; i < 20; i++ {
		swrite(t, s, fmt.Sprintf("/keep/%d", i), strings.Repeat(fmt.Sprint(i), 50000))
	}
	s.Checkpoint(ctx, "keep", "")
	s.Close(ctx, false)
	e.branch(ctx, "gcfs", "scratch", "main")
	sc := e.open(ctx, "gcfs", "scratch", client.Checkpointed)
	// Commit 1: content that becomes garbage and is never reused.
	for i := 0; i < 20; i++ {
		swrite(t, sc, fmt.Sprintf("/garbage/%d", i), strings.Repeat("unique-garbage-"+fmt.Sprint(i), 30000))
	}
	sc.Checkpoint(ctx, "", "")
	// Commit 2 (separate pack): content a concurrent writer will revive.
	for i := 0; i < 20; i++ {
		swrite(t, sc, fmt.Sprintf("/revivable/%d", i), strings.Repeat("g"+fmt.Sprint(i), 40000))
	}
	sc.Checkpoint(ctx, "", "")
	sc.Close(ctx, false)
	if _, err := e.c.FS.DeleteBranch(ctx, connect.NewRequest(&pb.DeleteBranchRequest{Filesystem: "gcfs", Name: "scratch"})); err != nil {
		t.Fatal(err)
	}
	gcRun := func(dry bool) gc.Report {
		r, err := e.c.FS.GarbageCollect(ctx, connect.NewRequest(&pb.GarbageCollectRequest{DryRun: dry, KeepCheckpoints: 1}))
		if err != nil {
			t.Fatal(err)
		}
		var rep gc.Report
		json.Unmarshal([]byte(r.Msg.ReportJson), &rep)
		return rep
	}
	dry := gcRun(true)
	if dry.Swept != 0 {
		t.Fatal("dry run swept")
	}
	time.Sleep(3500 * time.Millisecond) // past the grace window

	// Concurrently: a writer keeps committing files whose content dedups
	// against the old (garbage-candidate) objects.
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		w := e.open(context.Background(), "gcfs", "main", client.Checkpointed)
		defer w.Close(context.Background(), false)
		for i := 0; ; i++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			// Same bytes as /garbage/<n>: dedup Lookup touches those objects.
			swrite(t, w, fmt.Sprintf("/revived/%d", i%20), strings.Repeat("g"+fmt.Sprint(i%20), 40000))
			if _, _, err := w.Checkpoint(context.Background(), "", ""); err != nil {
				done <- err
				return
			}
		}
	}()
	rep := gcRun(false)
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	t.Logf("gc: swept=%d bytes=%d live_objects=%d live_packs=%d skipped_touched=%d", rep.Swept, rep.SweptBytes, rep.LiveObjects, rep.LivePacks, rep.SkippedTouched)

	// Every retained snapshot's tree must be fully present in storage.
	f, _ := e.svc.Meta.GetFilesystem(ctx, e.tenant, "gcfs")
	snaps, _ := e.svc.Meta.ListSnapshots(ctx, f.ID, true, 10000)
	env, _ := e.svc.Env(e.tenant, f.Config)
	env.Reader.PurgeMemory()
	for _, sn := range snaps {
		if _, err := gc.Verify(ctx, env, e.svc.Store, e.tenant, sn.Root); err != nil {
			t.Fatalf("snapshot %s (%s) lost objects after GC: %v", sn.ID, sn.Kind, err)
		}
	}
	// A cold reader sees intact data.
	cold := e.open(ctx, "gcfs", "main", client.Immutable)
	defer cold.Close(ctx, false)
	for i := 0; i < 20; i++ {
		if got := sread(t, cold, fmt.Sprintf("/keep/%d", i)); got != strings.Repeat(fmt.Sprint(i), 50000) {
			t.Fatalf("keep/%d corrupted", i)
		}
	}
	for i := 0; i < 20; i++ {
		p := fmt.Sprintf("/revived/%d", i)
		if _, _, err := cold.Volume.Resolve(ctx, p, false); err == nil {
			if got := sread(t, cold, p); got != strings.Repeat("g"+fmt.Sprint(i), 40000) {
				t.Fatalf("%s corrupted after concurrent GC", p)
			}
		}
	}
	if rep.Swept == 0 {
		t.Fatal("expected GC to reclaim the deleted branch's unique objects")
	}
	_ = bytes.Equal
}
