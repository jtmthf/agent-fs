// Command afs is the agentfs command-line client.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"agentfs/pkg/client"
	pb "agentfs/pkg/protocol/agentfs/v1"
)

// experimentCmds are platform-specific commands registered by init().
var experimentCmds []func() *cobra.Command

var (
	flagServer   string
	flagToken    string
	flagJSON     bool
	flagCacheDir string
)

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func cl() *client.Client { return client.New(flagServer, flagToken) }

func ctx() context.Context {
	c, _ := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	return c
}

// out prints a protobuf message as JSON (--json) or via the human printer.
func out(m proto.Message, human func()) {
	if flagJSON || human == nil {
		b, _ := protojson.MarshalOptions{Multiline: true, EmitUnpopulated: false}.Marshal(m)
		fmt.Println(string(b))
		return
	}
	human()
}

func outJSON(v any, human func()) {
	if flagJSON || human == nil {
		b, _ := json.MarshalIndent(v, "", "  ")
		fmt.Println(string(b))
		return
	}
	human()
}

func table(header string, rows func(w io.Writer)) {
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, header)
	rows(w)
	w.Flush()
}

func ms(t int64) string {
	if t == 0 {
		return "-"
	}
	return time.UnixMilli(t).Format("2006-01-02 15:04:05")
}

func short(s string) string {
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

func human(n int64) string {
	f := float64(n)
	for _, u := range []string{"B", "KiB", "MiB", "GiB", "TiB"} {
		if f < 1024 || u == "TiB" {
			if u == "B" {
				return fmt.Sprintf("%d B", n)
			}
			return fmt.Sprintf("%.1f %s", f, u)
		}
		f /= 1024
	}
	return ""
}

// splitTarget parses "fs[@ref][:/path]".
func splitTarget(s string) (fs, ref, path string) {
	if i := strings.Index(s, ":"); i >= 0 {
		s, path = s[:i], s[i+1:]
	}
	if i := strings.Index(s, "@"); i >= 0 {
		s, ref = s[:i], s[i+1:]
	}
	if path == "" {
		path = "/"
	}
	return s, ref, path
}

func main() {
	root := &cobra.Command{Use: "afs", Short: "agentfs: an agent-native, object-backed, versioned filesystem", SilenceUsage: true}
	root.PersistentFlags().StringVar(&flagServer, "server", envOr("AFS_SERVER", "http://localhost:7070"), "agentfs server URL ($AFS_SERVER)")
	root.PersistentFlags().StringVar(&flagToken, "token", envOr("AFS_TOKEN", "dev-admin-token"), "API token ($AFS_TOKEN)")
	root.PersistentFlags().BoolVar(&flagJSON, "json", false, "machine-readable JSON output")
	root.PersistentFlags().StringVar(&flagCacheDir, "cache-dir", envOr("AFS_CACHE_DIR", filepath.Join(os.TempDir(), "agentfs-cache")), "local cache directory ($AFS_CACHE_DIR)")

	root.AddCommand(fsCommands()...)
	root.AddCommand(branchCmd(), snapshotCmd(), restoreCmd(), promoteCmd(), diffCmd(), conflictsCmd())
	root.AddCommand(fileCommands()...)
	root.AddCommand(importCmd(), exportCmd(), cacheCmd(), gcCmd(), usageCmd())
	root.AddCommand(mountCmd(), ctlCmd(), benchmarkCmd())
	for _, f := range experimentCmds {
		root.AddCommand(f())
	}
	if err := root.Execute(); err != nil {
		code := 1
		if e := client.Errno(err); e != syscall.EIO {
			code = 2
		}
		os.Exit(code)
	}
}

func fsCommands() []*cobra.Command {
	var chunker string
	var inlineMax, packThreshold int32
	var noCompress bool
	create := &cobra.Command{Use: "create NAME", Short: "Create a filesystem", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		req := &pb.CreateFilesystemRequest{Name: a[0], Config: &pb.FSConfig{Chunker: chunker, InlineMax: inlineMax, PackThreshold: packThreshold}}
		if noCompress {
			f := false
			req.Config.Compress = &f
		}
		r, err := cl().FS.CreateFilesystem(ctx(), connect.NewRequest(req))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			fmt.Printf("created %s (%s), branch %s at %s\n", r.Msg.Filesystem.Name, r.Msg.Filesystem.Id, r.Msg.Filesystem.DefaultBranch, short(r.Msg.Initial.Root))
		})
		return nil
	}}
	create.Flags().StringVar(&chunker, "chunker", "", `chunking strategy, e.g. "fastcdc:1M" (default), "fixed:4M"`)
	create.Flags().Int32Var(&inlineMax, "inline-max", 0, "inline files up to this size in metadata")
	create.Flags().Int32Var(&packThreshold, "pack-threshold", 0, "pack objects smaller than this (-1 disables packing)")
	create.Flags().BoolVar(&noCompress, "no-compress", false, "disable zstd compression")

	list := &cobra.Command{Use: "list", Aliases: []string{"ls-fs"}, Short: "List filesystems", RunE: func(cmd *cobra.Command, a []string) error {
		r, err := cl().FS.ListFilesystems(ctx(), connect.NewRequest(&pb.ListFilesystemsRequest{}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			table("NAME\tID\tDEFAULT\tCLONED FROM\tCREATED", func(w io.Writer) {
				for _, f := range r.Msg.Filesystems {
					fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", f.Name, f.Id, f.DefaultBranch, short(f.ClonedFrom), ms(f.CreatedAtUnixMs))
				}
			})
		})
		return nil
	}}
	inspect := &cobra.Command{Use: "inspect FS", Short: "Show a filesystem's branches, mounts and stats", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		r, err := cl().FS.GetFilesystem(ctx(), connect.NewRequest(&pb.GetFilesystemRequest{Name: a[0]}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			f := r.Msg.Filesystem
			fmt.Printf("filesystem %s (%s) tenant=%s default=%s named_snapshots=%d\n", f.Name, f.Id, f.TenantId, f.DefaultBranch, r.Msg.NamedSnapshots)
			if s := r.Msg.HeadStats; s != nil {
				fmt.Printf("default head: %d files, %d dirs, %d symlinks, %s logical\n", s.Files, s.Dirs, s.Symlinks, human(int64(s.LogicalBytes)))
			}
			fmt.Println()
			table("BRANCH\tHEAD ROOT\tGEN\tLEASE\tUPDATED", func(w io.Writer) {
				for _, b := range r.Msg.Branches {
					lease := "-"
					if b.LeaseHolder != "" && b.LeaseExpiresUnixMs > time.Now().UnixMilli() {
						lease = b.LeaseHolder + " (" + b.LeaseMode + ")"
					}
					fmt.Fprintf(w, "%s\t%s\t%d\t%s\t%s\n", b.Name, short(b.HeadRoot), b.Generation, lease, ms(b.UpdatedAtUnixMs))
				}
			})
			if len(r.Msg.Mounts) > 0 {
				fmt.Println()
				table("MOUNT\tCLIENT\tREF\tMODE\tHEARTBEAT", func(w io.Writer) {
					for _, m := range r.Msg.Mounts {
						ref := m.Branch
						if ref == "" {
							ref = short(m.SnapshotId)
						}
						fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", short(m.Id), short(m.ClientId), ref, m.Mode, ms(m.HeartbeatUnixMs))
					}
				})
			}
		})
		return nil
	}}
	del := &cobra.Command{Use: "delete FS", Short: "Delete a filesystem (objects are reclaimed by gc)", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		_, err := cl().FS.DeleteFilesystem(ctx(), connect.NewRequest(&pb.DeleteFilesystemRequest{Name: a[0]}))
		if err == nil && !flagJSON {
			fmt.Println("deleted", a[0])
		}
		return err
	}}
	clone := &cobra.Command{Use: "clone SRC[@REF] NAME", Short: "Clone a filesystem (metadata-only, copy-on-write)", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		fs, ref, _ := splitTarget(a[0])
		start := time.Now()
		r, err := cl().FS.CloneFilesystem(ctx(), connect.NewRequest(&pb.CloneFilesystemRequest{Source: fs, Ref: ref, Name: a[1]}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			fmt.Printf("cloned %s -> %s (%s) in %s\n", a[0], r.Msg.Filesystem.Name, r.Msg.Filesystem.Id, time.Since(start).Round(time.Millisecond))
		})
		return nil
	}}
	return []*cobra.Command{create, list, inspect, del, clone}
}

func branchCmd() *cobra.Command {
	c := &cobra.Command{Use: "branch", Short: "Manage branches"}
	var from string
	create := &cobra.Command{Use: "create FS NAME", Short: "Create a branch (O(1), copy-on-write)", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		start := time.Now()
		r, err := cl().FS.CreateBranch(ctx(), connect.NewRequest(&pb.CreateBranchRequest{Filesystem: a[0], Name: a[1], From: from}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			fmt.Printf("branch %s at %s (%s)\n", r.Msg.Name, short(r.Msg.HeadRoot), time.Since(start).Round(time.Microsecond))
		})
		return nil
	}}
	create.Flags().StringVar(&from, "from", "", "source branch or snapshot (default: default branch)")
	list := &cobra.Command{Use: "list FS", Short: "List branches", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		r, err := cl().FS.ListBranches(ctx(), connect.NewRequest(&pb.ListBranchesRequest{Filesystem: a[0]}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			table("BRANCH\tHEAD\tROOT\tGEN\tUPDATED", func(w io.Writer) {
				for _, b := range r.Msg.Branches {
					fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\n", b.Name, short(b.HeadId), short(b.HeadRoot), b.Generation, ms(b.UpdatedAtUnixMs))
				}
			})
		})
		return nil
	}}
	var force bool
	del := &cobra.Command{Use: "delete FS NAME", Short: "Delete a branch", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		_, err := cl().FS.DeleteBranch(ctx(), connect.NewRequest(&pb.DeleteBranchRequest{Filesystem: a[0], Name: a[1], Force: force}))
		if err == nil && !flagJSON {
			fmt.Println("deleted branch", a[1])
		}
		return err
	}}
	del.Flags().BoolVar(&force, "force", false, "delete even if leased")
	c.AddCommand(create, list, del)
	return c
}

func snapshotCmd() *cobra.Command {
	c := &cobra.Command{Use: "snapshot", Short: "Manage snapshots"}
	var msg string
	create := &cobra.Command{Use: "create FS[@BRANCH] NAME", Short: "Snapshot a branch head (O(1))", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		fs, br, _ := splitTarget(a[0])
		r, err := cl().FS.CreateSnapshot(ctx(), connect.NewRequest(&pb.CreateSnapshotRequest{Filesystem: fs, Branch: br, Name: a[1], Message: msg}))
		if err != nil {
			return err
		}
		out(r.Msg, func() { fmt.Printf("snapshot %s (%s) root %s\n", r.Msg.Name, r.Msg.Id, short(r.Msg.Root)) })
		return nil
	}}
	create.Flags().StringVarP(&msg, "message", "m", "", "message")
	var all bool
	var limit int32
	list := &cobra.Command{Use: "list FS", Short: "List snapshots", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		r, err := cl().FS.ListSnapshots(ctx(), connect.NewRequest(&pb.ListSnapshotsRequest{Filesystem: a[0], All: all, Limit: limit}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			table("NAME\tID\tKIND\tBRANCH\tROOT\tFILES\tLOGICAL\tCREATED", func(w io.Writer) {
				for _, s := range r.Msg.Snapshots {
					name := s.Name
					if name == "" {
						name = "-"
					}
					fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\n", name, short(s.Id), s.Kind, s.Branch, short(s.Root), s.Files, human(s.LogicalBytes), ms(s.CreatedAtUnixMs))
				}
			})
		})
		return nil
	}}
	list.Flags().BoolVar(&all, "all", false, "include unnamed checkpoints")
	list.Flags().Int32Var(&limit, "limit", 100, "maximum results")
	del := &cobra.Command{Use: "delete FS SNAPSHOT", Short: "Delete a snapshot", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		_, err := cl().FS.DeleteSnapshot(ctx(), connect.NewRequest(&pb.DeleteSnapshotRequest{Filesystem: a[0], Ref: a[1]}))
		if err == nil && !flagJSON {
			fmt.Println("deleted snapshot", a[1])
		}
		return err
	}}
	c.AddCommand(create, list, del)
	return c
}

func restoreCmd() *cobra.Command {
	var expected string
	c := &cobra.Command{Use: "restore FS BRANCH REF", Short: "Reset a branch to a snapshot or another branch's head", Args: cobra.ExactArgs(3), RunE: func(cmd *cobra.Command, a []string) error {
		r, err := cl().FS.Restore(ctx(), connect.NewRequest(&pb.RestoreRequest{Filesystem: a[0], Branch: a[1], Ref: a[2], ExpectedHead: expected}))
		if err != nil {
			return err
		}
		out(r.Msg, func() { fmt.Printf("%s now at %s\n", a[1], short(r.Msg.HeadRoot)) })
		return nil
	}}
	c.Flags().StringVar(&expected, "expected-head", "", "fail unless the branch head is this root or ref (compare-and-swap)")
	return c
}

func promoteCmd() *cobra.Command {
	var expected, target string
	c := &cobra.Command{Use: "promote FS SOURCE", Short: "Make a branch or snapshot the head of the target branch", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		r, err := cl().FS.Promote(ctx(), connect.NewRequest(&pb.PromoteRequest{Filesystem: a[0], Source: a[1], Target: target, ExpectedHead: expected}))
		if err != nil {
			return err
		}
		out(r.Msg, func() { fmt.Printf("promoted %s -> %s (root %s)\n", a[1], r.Msg.Name, short(r.Msg.HeadRoot)) })
		return nil
	}}
	c.Flags().StringVar(&target, "to", "", "target branch (default: default branch)")
	c.Flags().StringVar(&expected, "expected-head", "", "fail unless the target head is this root or ref (compare-and-swap)")
	return c
}

func diffCmd() *cobra.Command {
	var expand, ignoreMtime, stat bool
	c := &cobra.Command{Use: "diff FS[@REF_A] [FS2@]REF_B", Short: "Compare two snapshots/branches (skips identical subtrees by hash)", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		fs, ra, _ := splitTarget(a[0])
		fsb, rb := "", a[1]
		if i := strings.Index(rb, "@"); i >= 0 {
			fsb, rb = rb[:i], rb[i+1:]
		}
		start := time.Now()
		r, err := cl().FS.Diff(ctx(), connect.NewRequest(&pb.DiffRequest{Filesystem: fs, RefA: ra, FilesystemB: fsb, RefB: rb, Expand: expand, IgnoreMtime: ignoreMtime}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			if !stat {
				for _, c := range r.Msg.Changes {
					sym := map[string]string{"added": "A", "removed": "D", "modified": "M", "metadata": "m", "type_changed": "T", "renamed": "R"}[c.Kind]
					if c.Kind == "renamed" {
						fmt.Printf("%s %s -> %s\n", sym, c.OldPath, c.Path)
					} else if c.Kind == "metadata" {
						fmt.Printf("%s %s (%s)\n", sym, c.Path, strings.Join(c.Fields, ","))
					} else {
						fmt.Printf("%s %s\n", sym, c.Path)
					}
				}
			}
			fmt.Fprintf(os.Stderr, "%d changes; %d dirs compared, %d identical subtrees skipped, %d entries examined in %s\n",
				len(r.Msg.Changes), r.Msg.DirsCompared, r.Msg.DirsSkipped, r.Msg.EntriesSeen, time.Since(start).Round(time.Millisecond))
		})
		return nil
	}}
	c.Flags().BoolVar(&expand, "expand", false, "list every file under added/removed directories")
	c.Flags().BoolVar(&ignoreMtime, "ignore-mtime", false, "ignore timestamp-only changes")
	c.Flags().BoolVar(&stat, "stat", false, "summary only")
	return c
}

func conflictsCmd() *cobra.Command {
	return &cobra.Command{Use: "conflicts FS BASE OURS THEIRS", Short: "Paths changed differently on two branches since a common base", Args: cobra.ExactArgs(4), RunE: func(cmd *cobra.Command, a []string) error {
		r, err := cl().FS.Conflicts(ctx(), connect.NewRequest(&pb.ConflictsRequest{Filesystem: a[0], Base: a[1], Ours: a[2], Theirs: a[3]}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			for _, c := range r.Msg.Conflicts {
				fmt.Printf("%s\tours=%s theirs=%s\n", c.Path, c.Ours, c.Theirs)
			}
			fmt.Fprintf(os.Stderr, "%d conflicts\n", len(r.Msg.Conflicts))
		})
		return nil
	}}
}

func gcCmd() *cobra.Command {
	var dry, quarantine bool
	var grace time.Duration
	var keep int32
	c := &cobra.Command{Use: "gc", Short: "Garbage-collect unreachable objects for this tenant", RunE: func(cmd *cobra.Command, a []string) error {
		r, err := cl().FS.GarbageCollect(ctx(), connect.NewRequest(&pb.GarbageCollectRequest{DryRun: dry, Quarantine: quarantine, GraceSeconds: int64(grace.Seconds()), KeepCheckpoints: keep}))
		if err != nil {
			return err
		}
		var v any
		json.Unmarshal([]byte(r.Msg.ReportJson), &v)
		outJSON(v, nil)
		return nil
	}}
	c.Flags().BoolVar(&dry, "dry-run", false, "report without deleting")
	c.Flags().BoolVar(&quarantine, "quarantine", false, "move instead of delete")
	c.Flags().DurationVar(&grace, "grace", 0, "grace period (default: server setting)")
	c.Flags().Int32Var(&keep, "keep-checkpoints", 0, "unnamed checkpoints to keep per branch (default: server setting)")
	return c
}

func usageCmd() *cobra.Command {
	return &cobra.Command{Use: "usage [FS]", Short: "Logical vs physical storage (one filesystem, or the whole tenant)", Args: cobra.MaximumNArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		req := &pb.UsageRequest{}
		if len(a) == 1 {
			req.Filesystem = a[0]
		}
		r, err := cl().FS.Usage(ctx(), connect.NewRequest(req))
		if err != nil {
			return err
		}
		var v map[string]any
		json.Unmarshal([]byte(r.Msg.UsageJson), &v)
		if len(a) == 1 {
			outJSON(v, func() {
				num := func(m map[string]any, k string) int64 { f, _ := m[k].(float64); return int64(f) }
				ph, _ := v["physical"].(map[string]any)
				fmt.Printf("filesystem:                 %s (%d branches, %d snapshots)\n", v["filesystem"], num(v, "branches"), num(v, "snapshots"))
				fmt.Printf("logical, default head:      %s\n", human(num(v, "logical_default_head_bytes")))
				fmt.Printf("logical, all branch heads:  %s\n", human(num(v, "logical_all_heads_bytes")))
				fmt.Printf("logical, all snapshots:     %s\n", human(num(v, "logical_all_snapshots_bytes")))
				fmt.Printf("unique after dedup:         %s in %d objects\n", human(num(ph, "unique_logical_bytes")), num(ph, "objects"))
				fmt.Printf("physical (stored):          %s\n", human(num(ph, "unique_stored_bytes")))
				fmt.Printf("sharing ratio:              %.1fx (dedup alone %.1fx)\n", v["sharing_ratio"], v["dedup_ratio"])
			})
			return nil
		}
		outJSON(v, func() {
			num := func(k string) int64 { f, _ := v[k].(float64); return int64(f) }
			fmt.Printf("branches:                 %d\n", num("branches"))
			fmt.Printf("snapshots:                %d\n", num("snapshots"))
			fmt.Printf("logical, branch heads:    %s\n", human(num("logical_head_bytes")))
			fmt.Printf("logical, all snapshots:   %s\n", human(num("logical_all_snapshot_bytes")))
			fmt.Printf("physical, object store:   %s in %d objects\n", human(num("physical_bytes")), num("physical_objects"))
			fmt.Printf("sharing ratio (heads):    %.2fx\n", v["sharing_ratio"])
		})
		return nil
	}}
}

func benchmarkCmd() *cobra.Command {
	var out, label string
	var scale float64
	c := &cobra.Command{Use: "benchmark [turns|branches|hydration|metascale|chunking]...", Short: "Run agent-workload benchmarks against the server (runs afs-bench)",
		RunE: func(cmd *cobra.Command, a []string) error {
			bin, err := exec.LookPath("afs-bench")
			if err != nil {
				return fmt.Errorf("afs-bench not found in PATH (go build ./cmd/afs-bench): %w", err)
			}
			args := append([]string{"-server", flagServer, "-token", flagToken, "-cache-dir", filepath.Join(flagCacheDir, "bench"), "-label", label, "-scale", fmt.Sprint(scale)}, a...)
			if out != "" {
				args = append([]string{"-out", out}, args...)
			}
			x := exec.CommandContext(ctx(), bin, args...)
			x.Stdout, x.Stderr = os.Stdout, os.Stderr
			return x.Run()
		}}
	c.Flags().StringVar(&out, "out", "", "append JSON results to this file")
	c.Flags().StringVar(&label, "label", "cli", "label recorded with results")
	c.Flags().Float64Var(&scale, "scale", 1, "dataset scale factor")
	return c
}
