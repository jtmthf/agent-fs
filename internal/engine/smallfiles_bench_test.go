package engine

import (
	"context"
	"fmt"
	"testing"

	"agentfs/internal/core"
)

// BenchmarkSmallFiles measures the engine cost of the 10k small-file
// workload in benchmarks/run.sh without FUSE, to separate engine time from
// kernel round trips.
func BenchmarkSmallFiles(b *testing.B) {
	ctx := context.Background()
	payload := make([]byte, 1024)
	for i := 0; i < b.N; i++ {
		h := newHarness(&testing.T{})
		v, err := h.env.OpenVolume(ctx, h.empty(), false)
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		inos := make([]core.Ino, 0, 10000)
		for j := 0; j < 10000; j++ {
			a, _, err := v.Create(ctx, core.RootIno, fmt.Sprintf("f%05d", j), NewInode{Type: core.TypeReg, Mode: 0o644}, true)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := v.Write(ctx, a.Ino, payload, 0); err != nil {
				b.Fatal(err)
			}
			inos = append(inos, a.Ino)
		}
		for j := range inos {
			if err := v.Unlink(ctx, core.RootIno, fmt.Sprintf("f%05d", j)); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		v.Close()
	}
}
