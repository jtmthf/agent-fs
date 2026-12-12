//go:build linux

package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/spf13/cobra"

	"agentfs/internal/chunker"
	"agentfs/internal/fusefs"
	"agentfs/internal/objects"
	"agentfs/pkg/client"
)

func mountCmd() *cobra.Command {
	var mode string
	var every, ttl time.Duration
	var debug, allowOther, discard, readOnly bool
	var ready, memCache string
	c := &cobra.Command{Use: "mount FS[@REF] MOUNTPOINT", Short: "Mount a filesystem with FUSE (Linux)", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		c := context.Background()
		if readOnly {
			mode = string(client.Immutable)
		}
		memBytes, err := chunker.ParseSize(memCache)
		if err != nil {
			return err
		}
		s, st, err := openSession(c, a[0], client.Mode(mode), "fuse", func(o *client.SessionOptions) {
			o.CheckpointEvery = every
			// The kernel page cache already holds file data (FOPEN_KEEP_CACHE),
			// so the daemon's own memory cache can stay small; the disk cache
			// holds the rest.
			rc := objects.DefaultReaderConfig()
			rc.MemBytes, rc.SegMemBytes = memBytes, memBytes/2
			o.Reader = &rc
		})
		if err != nil {
			return err
		}
		fo := fusefs.Options{ReadOnly: s.Mode() == client.Immutable, EntryTTL: ttl, AttrTTL: ttl, Debug: debug, AllowOther: allowOther, FsName: "agentfs:" + a[0]}
		if s.Mode() == client.Durable {
			fo.Barrier = s.Barrier
		}
		root, opts := fusefs.NewRoot(s.Volume, fo)
		mstart := time.Now()
		srv, err := fs.Mount(a[1], root, opts)
		if err != nil {
			s.Close(c, true)
			return fmt.Errorf("fuse mount: %w", err)
		}
		stopCtl, err := serveControl(a[1], s)
		if err != nil {
			slog.Warn("control socket unavailable", "err", err)
			stopCtl = func() {}
		}
		slog.Info("mounted", "fs", a[0], "at", a[1], "mode", s.Mode(), "head", s.Head(),
			"open_ms", st.Total.Milliseconds(), "fuse_mount_ms", time.Since(mstart).Milliseconds())
		if ready != "" {
			os.WriteFile(ready, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0o644)
		}
		sig := make(chan os.Signal, 2)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
		go func() {
			for range sig {
				slog.Info("unmounting", "at", a[1])
				for i := 0; i < 50; i++ {
					if err := srv.Unmount(); err == nil {
						return
					} else if i == 49 {
						// Still busy after 10s: detach lazily so new
						// accesses fail, and finish when the last user
						// lets go (signal again to retry).
						slog.Error("unmount busy; detaching lazily", "err", err)
						syscall.Unmount(a[1], syscall.MNT_DETACH)
					}
					time.Sleep(200 * time.Millisecond)
				}
			}
		}()
		srv.Wait()
		stopCtl()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		if err := s.Close(ctx, discard); err != nil {
			return fmt.Errorf("final checkpoint failed (changes since the last checkpoint are lost): %w", err)
		}
		slog.Info("unmounted", "head", s.Head())
		return nil
	}}
	c.Flags().StringVar(&mode, "mode", "checkpointed", "immutable | checkpointed | durable")
	c.Flags().BoolVar(&readOnly, "read-only", false, "same as --mode immutable")
	c.Flags().DurationVar(&every, "checkpoint-every", 0, "auto-checkpoint interval (checkpointed mode)")
	c.Flags().DurationVar(&ttl, "cache-ttl", time.Hour, "kernel entry/attr cache TTL (safe to be long: a mount is its branch's only writer)")
	c.Flags().BoolVar(&debug, "debug", false, "FUSE debug logging")
	c.Flags().BoolVar(&allowOther, "allow-other", false, "allow other users to access the mount")
	c.Flags().BoolVar(&discard, "discard", false, "discard uncommitted changes on unmount")
	c.Flags().StringVar(&ready, "ready-file", "", "write the pid here once mounted")
	c.Flags().StringVar(&memCache, "mem-cache", "64M", "in-memory object cache (plus half as much for pack segments)")
	return c
}
