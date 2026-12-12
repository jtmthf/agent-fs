package chunker

import (
	"bytes"
	"math/rand"
	"testing"
)

func cuts(c Chunker, data []byte) map[string]bool {
	out := map[string]bool{}
	off := 0
	for _, n := range Split(c, data) {
		out[string(data[off:off+n])] = true
		off += n
	}
	return out
}

func TestSplitCoversInput(t *testing.T) {
	data := make([]byte, 10<<20)
	rand.New(rand.NewSource(1)).Read(data)
	for _, c := range []Chunker{Fixed{Size: 1 << 20}, NewFastCDC(64 << 10)} {
		total := 0
		for _, n := range Split(c, data) {
			if n <= 0 || n > c.Max() {
				t.Fatalf("%s: bad chunk length %d", c.Name(), n)
			}
			total += n
		}
		if total != len(data) {
			t.Fatalf("%s: covered %d of %d", c.Name(), total, len(data))
		}
	}
}

func TestFastCDCAverage(t *testing.T) {
	data := make([]byte, 32<<20)
	rand.New(rand.NewSource(2)).Read(data)
	c := NewFastCDC(64 << 10)
	n := len(Split(c, data))
	avg := len(data) / n
	if avg < 32<<10 || avg > 128<<10 {
		t.Fatalf("average chunk %d far from 64K", avg)
	}
}

// Content-defined chunking must resynchronise after an insertion, so most
// chunks are shared; fixed-size chunking shifts every later chunk.
func TestInsertionResync(t *testing.T) {
	data := make([]byte, 8<<20)
	rand.New(rand.NewSource(3)).Read(data)
	edited := append(append(append([]byte{}, data[:1000]...), []byte("inserted bytes")...), data[1000:]...)
	for _, tc := range []struct {
		c       Chunker
		minKeep float64
		maxKeep float64
	}{
		{NewFastCDC(64 << 10), 0.9, 1},
		{Fixed{Size: 64 << 10}, 0, 0.05},
	} {
		a, b := cuts(tc.c, data), cuts(tc.c, edited)
		shared := 0
		for k := range a {
			if b[k] {
				shared++
			}
		}
		frac := float64(shared) / float64(len(a))
		if frac < tc.minKeep || frac > tc.maxKeep {
			t.Fatalf("%s: shared fraction %.2f outside [%.2f,%.2f]", tc.c.Name(), frac, tc.minKeep, tc.maxKeep)
		}
	}
}

func TestStreamingMatchesSplit(t *testing.T) {
	data := make([]byte, 3<<20)
	rand.New(rand.NewSource(4)).Read(data)
	c := NewFastCDC(64 << 10)
	want := Split(c, data)
	// Feed data in small windows, as the commit path does.
	var got []int
	buf := []byte{}
	src := bytes.NewReader(data)
	tmp := make([]byte, 50000)
	for {
		n, _ := src.Read(tmp)
		buf = append(buf, tmp[:n]...)
		final := n == 0
		for len(buf) > 0 {
			k := c.Next(buf, final)
			if k == 0 {
				break
			}
			got = append(got, k)
			buf = buf[k:]
		}
		if final {
			break
		}
	}
	if len(got) != len(want) {
		t.Fatalf("streaming produced %d chunks, split %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("chunk %d: %d vs %d", i, got[i], want[i])
		}
	}
}

func BenchmarkFastCDC(b *testing.B) {
	data := make([]byte, 64<<20)
	rand.New(rand.NewSource(5)).Read(data)
	c := NewFastCDC(1 << 20)
	b.SetBytes(int64(len(data)))
	for i := 0; i < b.N; i++ {
		Split(c, data)
	}
}
