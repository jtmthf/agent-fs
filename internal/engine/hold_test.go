package engine

import (
	"context"
	"testing"

	"agentfs/internal/core"
)

// An inode the kernel still references stays openable after it is unlinked
// (rename-over race), and is released once the kernel forgets it.
func TestHeldInodeSurvivesUnlink(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	v := h.open(h.empty(), false)
	a, _, err := v.Create(ctx, core.RootIno, "target", NewInode{Type: core.TypeReg, Mode: 0o644}, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.Write(ctx, a.Ino, []byte("old"), 0); err != nil {
		t.Fatal(err)
	}
	v.Hold(a.Ino) // kernel looked up "target"
	if err := v.Unlink(ctx, core.RootIno, "target"); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Open(ctx, a.Ino); err != nil {
		t.Fatalf("open of held, unlinked inode: %v", err)
	}
	buf := make([]byte, 3)
	if n, err := v.Read(ctx, a.Ino, buf, 0, nil); err != nil || string(buf[:n]) != "old" {
		t.Fatalf("read %q %v", buf[:n], err)
	}
	v.Release(a.Ino)
	v.Unhold(a.Ino) // kernel FORGET
	if _, err := v.Open(ctx, a.Ino); err == nil {
		t.Fatal("inode still reachable after release and forget")
	}
}
