//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"

	"agentfs/internal/chunker"
	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/internal/nbd"
	"agentfs/pkg/client"
)

func init() { experimentCmds = append(experimentCmds, nbdCmd, overlayCommitCmd) }

// nbdCmd: experiment C, a block device backed by a disk image in agentfs.
func nbdCmd() *cobra.Command {
	var device, image, mode, sizeStr string
	var ready string
	c := &cobra.Command{Use: "nbd FS[@BRANCH] --device /dev/nbd0", Short: "Experiment C: expose a disk image stored in agentfs as a block device", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		size, err := chunker.ParseSize(sizeStr)
		if err != nil {
			return err
		}
		ctx := context.Background()
		s, _, err := openSession(ctx, a[0], client.Mode(mode), "nbd")
		if err != nil {
			return err
		}
		v := s.Volume
		ino, attr, err := v.Resolve(ctx, image, true)
		if errors.Is(err, syscall.ENOENT) {
			parent, name, perr := v.ResolveParent(ctx, image)
			if perr != nil {
				return perr
			}
			if attr, _, err = v.Create(ctx, parent, name, engine.NewInode{Type: core.TypeReg, Mode: 0o600}, true); err != nil {
				return err
			}
			ino = attr.Ino
			sz := uint64(size)
			if attr, err = v.Setattr(ctx, ino, engine.SetAttr{Size: &sz}); err != nil {
				return err
			}
			slog.Info("created sparse disk image", "path", image, "size", sizeStr)
		} else if err != nil {
			return err
		}
		if _, err := v.Open(ctx, ino); err != nil {
			return err
		}
		srv := &nbd.Server{Vol: v, Ino: ino, Size: attr.Size}
		if s.Mode() == client.Durable {
			srv.Flush = s.Barrier
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		go srv.Serve(ln)
		port := fmt.Sprint(ln.Addr().(*net.TCPAddr).Port)
		out, err := exec.Command("nbd-client", "-N", "agentfs", "127.0.0.1", port, device, "-b", "4096", "-t", "300").CombinedOutput()
		if err != nil {
			s.Close(ctx, true)
			return fmt.Errorf("nbd-client: %v: %s", err, out)
		}
		stopCtl, _ := serveControl(device, s)
		slog.Info("block device ready", "device", device, "image", image, "size", attr.Size, "mode", s.Mode())
		if ready != "" {
			os.WriteFile(ready, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0o644)
		}
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		// The filesystem on the device must be unmounted first.
		if out, err := exec.Command("nbd-client", "-d", device).CombinedOutput(); err != nil {
			slog.Warn("nbd disconnect", "err", err, "out", string(out))
		}
		time.Sleep(200 * time.Millisecond)
		ln.Close()
		if stopCtl != nil {
			stopCtl()
		}
		v.Release(ino)
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		return s.Close(cctx, false)
	}}
	c.Flags().StringVar(&device, "device", "/dev/nbd0", "NBD device")
	c.Flags().StringVar(&image, "image", "/disk.img", "disk image path inside the filesystem")
	c.Flags().StringVar(&sizeStr, "size", "16G", "image size when creating it")
	c.Flags().StringVar(&mode, "mode", "checkpointed", "checkpointed | durable (FLUSH publishes a commit)")
	c.Flags().StringVar(&ready, "ready-file", "", "write the pid here once the device is ready")
	return c
}

// overlayCommitCmd: experiment B. Writes go to a local overlayfs upper
// directory at local-disk speed; this publishes the upper layer's changes
// onto a branch as one commit.
func overlayCommitCmd() *cobra.Command {
	var snap, msg string
	c := &cobra.Command{Use: "overlay-commit UPPERDIR FS[@BRANCH]", Short: "Experiment B: publish an overlayfs upper directory as a commit", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		ctx := context.Background()
		start := time.Now()
		s, _, err := openSession(ctx, a[1], client.Checkpointed, "overlay-commit")
		if err != nil {
			return err
		}
		defer s.Close(context.Background(), true)
		v := s.Volume
		upper := filepath.Clean(a[0])
		var nFiles, nDirs, nWhiteouts, nLinks int
		var nBytes int64
		setMeta := func(p string, info fs.FileInfo, ino core.Ino) {
			st := info.Sys().(*syscall.Stat_t)
			mode := uint32(info.Mode().Perm()) | uint32(st.Mode&(syscall.S_ISUID|syscall.S_ISGID|syscall.S_ISVTX))
			mt := info.ModTime().UnixNano()
			v.Setattr(ctx, ino, engine.SetAttr{Mode: &mode, Uid: &st.Uid, Gid: &st.Gid, Mtime: &mt})
			// Copy user xattrs (overlay's own trusted.overlay.* are not data).
			if sz, err := unix.Llistxattr(filepath.Join(upper, p), nil); err == nil && sz > 0 {
				buf := make([]byte, sz)
				if n, err := unix.Llistxattr(filepath.Join(upper, p), buf); err == nil {
					for _, name := range strings.Split(strings.TrimRight(string(buf[:n]), "\x00"), "\x00") {
						if !strings.HasPrefix(name, "user.") {
							continue
						}
						val := make([]byte, 64<<10)
						if k, err := unix.Lgetxattr(filepath.Join(upper, p), name, val); err == nil {
							v.SetXattr(ctx, ino, name, val[:k], 0)
						}
					}
				}
			}
		}
		err = filepath.Walk(upper, func(full string, info fs.FileInfo, err error) error {
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(upper, full)
			p := "/" + filepath.ToSlash(rel)
			if rel == "." {
				return nil
			}
			st := info.Sys().(*syscall.Stat_t)
			switch {
			case info.Mode()&fs.ModeCharDevice != 0 && st.Rdev == 0:
				// Whiteout: the lower entry was deleted.
				if err := v.Remove(ctx, p, true); err != nil && !errors.Is(err, syscall.ENOENT) {
					return err
				}
				nWhiteouts++
			case info.IsDir():
				buf := make([]byte, 8)
				if n, err := unix.Lgetxattr(full, "trusted.overlay.opaque", buf); err == nil && string(buf[:n]) == "y" {
					// Opaque directory replaces the lower one entirely.
					if err := v.Remove(ctx, p, true); err != nil && !errors.Is(err, syscall.ENOENT) {
						return err
					}
				}
				if _, a, err := v.Resolve(ctx, p, false); err == nil && a.Type != core.TypeDir {
					v.Remove(ctx, p, true)
				}
				if err := v.MkdirAll(ctx, p, uint32(info.Mode().Perm()), st.Uid, st.Gid); err != nil {
					return err
				}
				if ino, _, err := v.Resolve(ctx, p, false); err == nil {
					setMeta(rel, info, ino)
				}
				nDirs++
			case info.Mode()&fs.ModeSymlink != 0:
				target, err := os.Readlink(full)
				if err != nil {
					return err
				}
				v.Remove(ctx, p, true)
				parent, name, err := v.ResolveParent(ctx, p)
				if err != nil {
					return err
				}
				if _, _, err := v.Create(ctx, parent, name, engine.NewInode{Type: core.TypeSymlink, Mode: 0o777, Uid: st.Uid, Gid: st.Gid, Target: target}, true); err != nil {
					return err
				}
				nLinks++
			case info.Mode().IsRegular():
				if _, a, err := v.Resolve(ctx, p, false); err == nil && a.Type == core.TypeDir {
					v.Remove(ctx, p, true)
				}
				f, err := os.Open(full)
				if err != nil {
					return err
				}
				a, err := v.WriteFile(ctx, p, f, engine.WriteOptions{Mode: uint32(info.Mode().Perm()), Uid: st.Uid, Gid: st.Gid})
				f.Close()
				if err != nil {
					return err
				}
				setMeta(rel, info, a.Ino)
				nFiles++
				nBytes += info.Size()
			}
			return nil
		})
		if err != nil {
			return err
		}
		applied := time.Since(start)
		sn, res, err := s.Checkpoint(ctx, snap, msg)
		if err != nil {
			return err
		}
		report := map[string]any{"files": nFiles, "dirs": nDirs, "whiteouts": nWhiteouts, "symlinks": nLinks, "bytes": nBytes,
			"apply_seconds": applied.Seconds(), "commit": res, "total_seconds": time.Since(start).Seconds(), "snapshot": sn}
		outJSON(report, func() {
			fmt.Printf("published upper layer: %d files (%s), %d dirs, %d whiteouts, %d symlinks in %s (commit %s, %d new objects, %d dedup hits)\n",
				nFiles, human(nBytes), nDirs, nWhiteouts, nLinks, time.Since(start).Round(time.Millisecond), res.Total.Round(time.Millisecond), res.Objects.Objects, res.Objects.DedupHits)
		})
		return nil
	}}
	c.Flags().StringVar(&snap, "snapshot", "", "also name the resulting snapshot")
	c.Flags().StringVarP(&msg, "message", "m", "overlay commit", "commit message")
	return c
}
