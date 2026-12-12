package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"agentfs/internal/cache"
	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/internal/obs"
	"agentfs/pkg/client"
)

func openSession(c context.Context, target string, mode client.Mode, kind string, tune ...func(*client.SessionOptions)) (*client.Session, client.OpenStats, error) {
	fsName, ref, _ := splitTarget(target)
	o := client.SessionOptions{Filesystem: fsName, Ref: ref, Mode: mode, CacheDir: flagCacheDir, ClientKind: kind}
	for _, f := range tune {
		f(&o)
	}
	return cl().Open(c, o)
}

func urlq(s string) string { return url.QueryEscape(s) }

// sessionStats is what `afs ctl stats` and benchmarks report.
func sessionStats(s *client.Session) map[string]any {
	root, _ := s.Volume.Base()
	return map[string]any{
		"filesystem": s.FS.Name,
		"branch":     s.Branch,
		"mode":       s.Mode(),
		"head":       s.Head(),
		"root":       root.String(),
		"dirty":      s.Volume.Dirty(),
		"fenced":     fmt.Sprint(s.Fenced()),
		"tree":       s.Volume.Stats(),
		"transfer":   s.Remote.Stats(),
		"disk_cache": s.Disk.Stats(),
		"mem_cache":  s.Env.Reader.MemUsed(),
		"counters":   obs.Snapshot(),
		"latency":    obs.LatencySnapshot(),
	}
}

func importCmd() *cobra.Command {
	var snap, msg string
	var jobs int
	c := &cobra.Command{Use: "import LOCAL_DIR FS[@BRANCH][:/DEST]", Short: "Copy a local directory tree into a branch and checkpoint it", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		c := ctx()
		_, _, dest := splitTarget(a[1])
		start := time.Now()
		s, _, err := openSession(c, a[1], client.Checkpointed, "cli-import")
		if err != nil {
			return err
		}
		defer s.Close(context.Background(), true)
		v := s.Volume
		var files, dirs, links atomic.Int64
		var bytes atomic.Int64
		type job struct {
			src, dst string
			info     fs.FileInfo
		}
		work := make(chan job, 256)
		var wg sync.WaitGroup
		var firstErr error
		var errMu sync.Mutex
		fail := func(err error) {
			errMu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			errMu.Unlock()
		}
		for i := 0; i < jobs; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := range work {
					f, err := os.Open(j.src)
					if err != nil {
						fail(err)
						continue
					}
					st := j.info.Sys().(*syscall.Stat_t)
					attr, err := v.WriteFile(c, j.dst, f, engine.WriteOptions{Mode: uint32(j.info.Mode().Perm()), Uid: st.Uid, Gid: st.Gid})
					f.Close()
					if err != nil {
						fail(fmt.Errorf("%s: %w", j.dst, err))
						continue
					}
					mt := j.info.ModTime().UnixNano()
					v.Setattr(c, attr.Ino, engine.SetAttr{Mtime: &mt})
					files.Add(1)
					bytes.Add(j.info.Size())
				}
			}()
		}
		src := filepath.Clean(a[0])
		werr := filepath.Walk(src, func(p string, info fs.FileInfo, err error) error {
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(src, p)
			dst := filepath.ToSlash(filepath.Join(dest, rel))
			st := info.Sys().(*syscall.Stat_t)
			switch {
			case info.IsDir():
				if err := v.MkdirAll(c, dst, uint32(info.Mode().Perm()), st.Uid, st.Gid); err != nil {
					return err
				}
				dirs.Add(1)
			case info.Mode()&fs.ModeSymlink != 0:
				target, err := os.Readlink(p)
				if err != nil {
					return err
				}
				parent, name, err := v.ResolveParent(c, dst)
				if err != nil {
					return err
				}
				if _, _, err := v.Create(c, parent, name, engine.NewInode{Type: core.TypeSymlink, Mode: 0o777, Uid: st.Uid, Gid: st.Gid, Target: target}, false); err != nil && !errors.Is(err, syscall.EEXIST) {
					return err
				}
				links.Add(1)
			case info.Mode().IsRegular():
				work <- job{p, dst, info}
			}
			return nil
		})
		close(work)
		wg.Wait()
		if werr != nil {
			return werr
		}
		if firstErr != nil {
			return firstErr
		}
		copied := time.Since(start)
		sn, res, err := s.Checkpoint(c, snap, msg)
		if err != nil {
			return err
		}
		head := ""
		if sn != nil {
			head = sn.Id
		}
		report := map[string]any{"files": files.Load(), "dirs": dirs.Load(), "symlinks": links.Load(), "bytes": bytes.Load(),
			"copy_seconds": copied.Seconds(), "commit": res, "total_seconds": time.Since(start).Seconds(), "snapshot": head, "transfer": s.Remote.Stats()}
		outJSON(report, func() {
			fmt.Printf("imported %d files, %d dirs, %d symlinks (%s) in %s; commit %s: %d objects (%d packs), %s stored, %d dedup hits\n",
				files.Load(), dirs.Load(), links.Load(), human(bytes.Load()), copied.Round(time.Millisecond), res.Total.Round(time.Millisecond),
				res.Objects.Objects, res.Objects.Packs, human(res.Objects.StoredBytes), res.Objects.DedupHits)
		})
		return nil
	}}
	c.Flags().StringVar(&snap, "snapshot", "", "also name the resulting snapshot")
	c.Flags().StringVarP(&msg, "message", "m", "import", "commit message")
	c.Flags().IntVarP(&jobs, "jobs", "j", 16, "parallel file copies")
	return c
}

func exportCmd() *cobra.Command {
	return &cobra.Command{Use: "export FS[@REF][:/PATH] LOCAL_DIR", Short: "Copy a tree out of a snapshot or branch", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		c := ctx()
		_, _, p := splitTarget(a[0])
		s, _, err := openSession(c, a[0], client.Immutable, "cli-export")
		if err != nil {
			return err
		}
		defer s.Close(context.Background(), true)
		v := s.Volume
		start := time.Now()
		var n, b int64
		err = v.Walk(c, p, func(path string, at engine.Attr) error {
			rel := path[len(p):]
			dst := filepath.Join(a[1], filepath.FromSlash(rel))
			switch at.Type {
			case core.TypeDir:
				return os.MkdirAll(dst, os.FileMode(at.Mode&0o7777)|0o700)
			case core.TypeSymlink:
				t, err := v.Readlink(c, at.Ino)
				if err != nil {
					return err
				}
				os.Remove(dst)
				return os.Symlink(t, dst)
			case core.TypeReg:
				f, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, os.FileMode(at.Mode&0o7777))
				if err != nil {
					return err
				}
				buf := make([]byte, 1<<20)
				var ra engine.ReadAhead
				for off := int64(0); off < int64(at.Size); {
					k, err := v.Read(c, at.Ino, buf, off, &ra)
					if err != nil {
						f.Close()
						return err
					}
					if k == 0 {
						break
					}
					f.Write(buf[:k])
					off += int64(k)
				}
				f.Close()
				mt := time.Unix(0, at.Mtime)
				os.Chtimes(dst, mt, mt)
				n++
				b += int64(at.Size)
			}
			return nil
		})
		if err != nil {
			return err
		}
		outJSON(map[string]any{"files": n, "bytes": b, "seconds": time.Since(start).Seconds(), "transfer": s.Remote.Stats()}, func() {
			fmt.Printf("exported %d files (%s) in %s, %s fetched\n", n, human(b), time.Since(start).Round(time.Millisecond), human(s.Remote.Stats().FetchedBytes))
		})
		return nil
	}}
}

func cacheCmd() *cobra.Command {
	c := &cobra.Command{Use: "cache", Short: "Inspect and manage the local object cache"}
	tenantDirs := func() []string {
		m, _ := filepath.Glob(filepath.Join(flagCacheDir, "t-*"))
		return m
	}
	stats := &cobra.Command{Use: "stats", Short: "Local cache usage", RunE: func(cmd *cobra.Command, a []string) error {
		var all []cache.DiskStats
		for _, d := range tenantDirs() {
			dk, err := cache.OpenDisk(d, 1<<62)
			if err != nil {
				return err
			}
			all = append(all, dk.Stats())
		}
		outJSON(all, func() {
			for _, s := range all {
				fmt.Printf("%s: %s in %d entries\n", s.Dir, human(s.Used), s.Entries)
			}
		})
		return nil
	}}
	clear := &cobra.Command{Use: "clear", Short: "Delete the local cache", RunE: func(cmd *cobra.Command, a []string) error {
		for _, d := range tenantDirs() {
			if err := os.RemoveAll(d); err != nil {
				return err
			}
		}
		if !flagJSON {
			fmt.Println("cleared", flagCacheDir)
		}
		return nil
	}}
	var content bool
	var maxFile int64
	prewarm := &cobra.Command{Use: "prewarm FS[@REF][:/PATH]", Short: "Hydrate metadata (and optionally file data) into the local cache", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		c := ctx()
		_, _, p := splitTarget(a[0])
		s, _, err := openSession(c, a[0], client.Immutable, "cli-prewarm")
		if err != nil {
			return err
		}
		defer s.Close(context.Background(), true)
		start := time.Now()
		st, err := s.Volume.Prewarm(c, p, content, maxFile, 32)
		if err != nil {
			return err
		}
		outJSON(map[string]any{"prewarm": st, "seconds": time.Since(start).Seconds(), "transfer": s.Remote.Stats()}, func() {
			fmt.Printf("prewarmed %d dirs, %d files (%s) in %s; fetched %s in %d requests\n", st.Dirs, st.Files, human(st.Bytes),
				time.Since(start).Round(time.Millisecond), human(s.Remote.Stats().FetchedBytes), s.Remote.Stats().Fetches)
		})
		return nil
	}}
	prewarm.Flags().BoolVar(&content, "content", false, "also fetch file contents")
	prewarm.Flags().Int64Var(&maxFile, "max-file", 0, "skip files larger than this (0: no limit)")
	c.AddCommand(stats, clear, prewarm)
	return c
}

// --- mount control socket ---

func runDir() string { return envOr("AFS_RUN_DIR", filepath.Join(os.TempDir(), "agentfs-run")) }

func ctlSocket(mountpoint string) string {
	abs, _ := filepath.Abs(mountpoint)
	h := sha256.Sum256([]byte(abs))
	return filepath.Join(runDir(), hex.EncodeToString(h[:8])+".sock")
}

// serveControl exposes checkpoint/stats/prewarm for a running mount.
func serveControl(mountpoint string, s *client.Session) (func(), error) {
	os.MkdirAll(runDir(), 0o700)
	path := ctlSocket(mountpoint)
	os.Remove(path)
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	reply := func(w http.ResponseWriter, v any, err error) {
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		json.NewEncoder(w).Encode(v)
	}
	mux.HandleFunc("/checkpoint", func(w http.ResponseWriter, r *http.Request) {
		sn, res, err := s.Checkpoint(r.Context(), r.URL.Query().Get("name"), r.URL.Query().Get("message"))
		reply(w, map[string]any{"snapshot": sn, "commit": res}, err)
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) { reply(w, sessionStats(s), nil) })
	mux.HandleFunc("/prewarm", func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Query().Get("path")
		if p == "" {
			p = "/"
		}
		st, err := s.Volume.Prewarm(r.Context(), p, r.URL.Query().Get("content") == "1", 0, 32)
		reply(w, st, err)
	})
	mux.HandleFunc("/purge-memory", func(w http.ResponseWriter, r *http.Request) {
		s.Env.Reader.PurgeMemory()
		reply(w, map[string]bool{"ok": true}, nil)
	})
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	return func() { srv.Close(); os.Remove(path) }, nil
}

func ctlCmd() *cobra.Command {
	var name, msg string
	var content bool
	call := func(mountpoint, path string) error {
		hc := &http.Client{Transport: &http.Transport{DialContext: func(c context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(c, "unix", ctlSocket(mountpoint))
		}}}
		resp, err := hc.Post("http://afs"+path, "", nil)
		if err != nil {
			return fmt.Errorf("no agentfs mount control socket for %s: %w", mountpoint, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		os.Stdout.Write(b)
		if resp.StatusCode != 200 {
			return errors.New("request failed")
		}
		return nil
	}
	c := &cobra.Command{Use: "ctl", Short: "Control a running mount"}
	cp := &cobra.Command{Use: "checkpoint MOUNTPOINT", Short: "Checkpoint a mount (publish its changes)", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		return call(a[0], "/checkpoint?name="+urlq(name)+"&message="+urlq(msg))
	}}
	cp.Flags().StringVar(&name, "name", "", "name the snapshot")
	cp.Flags().StringVarP(&msg, "message", "m", "", "message")
	st := &cobra.Command{Use: "stats MOUNTPOINT", Short: "Mount statistics (cache, transfer, latency)", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		return call(a[0], "/stats")
	}}
	pw := &cobra.Command{Use: "prewarm MOUNTPOINT [PATH]", Short: "Hydrate a subtree into the mount's caches", Args: cobra.RangeArgs(1, 2), RunE: func(cmd *cobra.Command, a []string) error {
		p := "/"
		if len(a) > 1 {
			p = a[1]
		}
		q := "/prewarm?path=" + urlq(p)
		if content {
			q += "&content=1"
		}
		return call(a[0], q)
	}}
	pw.Flags().BoolVar(&content, "content", false, "also fetch file contents")
	pm := &cobra.Command{Use: "purge-memory MOUNTPOINT", Short: "Drop the mount's in-memory object cache", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		return call(a[0], "/purge-memory")
	}}
	c.AddCommand(cp, st, pw, pm)
	return c
}
