// Package chunker splits file data into chunks. Two strategies are
// provided: fixed-size chunking, and FastCDC content-defined chunking whose
// boundaries survive insertions and deletions.
package chunker

import (
	"fmt"
	"math/bits"
	"math/rand"
	"strings"
)

// Chunker finds chunk boundaries.
type Chunker interface {
	// Next returns the length of the next chunk at the start of data. If
	// final is false and no boundary is found before len(data), it returns
	// 0 to request more data (len(data) < Max()).
	Next(data []byte, final bool) int
	Max() int
	Name() string
}

// Split cuts data (a complete span) into chunk lengths.
func Split(c Chunker, data []byte) []int {
	var out []int
	for len(data) > 0 {
		n := c.Next(data, true)
		out = append(out, n)
		data = data[n:]
	}
	return out
}

// Fixed cuts at every Size bytes.
type Fixed struct{ Size int }

func (f Fixed) Next(data []byte, final bool) int {
	if len(data) >= f.Size {
		return f.Size
	}
	if final {
		return len(data)
	}
	return 0
}
func (f Fixed) Max() int     { return f.Size }
func (f Fixed) Name() string { return fmt.Sprintf("fixed-%d", f.Size) }

// FastCDC implements normalized content-defined chunking (Xia et al. 2016)
// with a gear rolling hash.
type FastCDC struct {
	min, avg, max int
	maskS, maskL  uint64
}

var gear [256]uint64

func init() {
	r := rand.New(rand.NewSource(0x6167656e74667321)) // deterministic table
	for i := range gear {
		gear[i] = r.Uint64()
	}
}

// NewFastCDC creates a content-defined chunker with the given average size;
// min = avg/4 and max = avg*4.
func NewFastCDC(avg int) *FastCDC {
	if avg < 256 {
		avg = 256
	}
	b := bits.Len(uint(avg)) - 1
	// Normalization level 2: harder mask before avg, easier after.
	return &FastCDC{
		min:   avg / 4,
		avg:   avg,
		max:   avg * 4,
		maskS: spreadMask(b + 2),
		maskL: spreadMask(b - 2),
	}
}

// spreadMask returns a mask with n one-bits spread across the upper word.
func spreadMask(n int) uint64 {
	var m uint64
	for i := 0; i < n; i++ {
		m |= 1 << (63 - uint(i)*(64/uint(max(n, 1))))
	}
	// Fall back to contiguous high bits if spreading collided.
	if bits.OnesCount64(m) != n {
		m = ^uint64(0) << (64 - uint(n))
	}
	return m
}

func (f *FastCDC) Max() int     { return f.max }
func (f *FastCDC) Name() string { return fmt.Sprintf("fastcdc-%d", f.avg) }

func (f *FastCDC) Next(data []byte, final bool) int {
	n := len(data)
	if n <= f.min {
		if final {
			return n
		}
		return 0
	}
	limit := n
	if limit > f.max {
		limit = f.max
	}
	norm := f.avg
	if norm > limit {
		norm = limit
	}
	var h uint64
	i := f.min
	for ; i < norm; i++ {
		h = (h << 1) + gear[data[i]]
		if h&f.maskS == 0 {
			return i + 1
		}
	}
	for ; i < limit; i++ {
		h = (h << 1) + gear[data[i]]
		if h&f.maskL == 0 {
			return i + 1
		}
	}
	if limit == f.max || final {
		return limit
	}
	return 0
}

// Parse builds a chunker from a spec such as "fixed:4M" or "fastcdc:1M".
func Parse(spec string) (Chunker, error) {
	kind, size, ok := strings.Cut(spec, ":")
	if !ok {
		return nil, fmt.Errorf("chunker spec %q: want kind:size", spec)
	}
	n, err := ParseSize(size)
	if err != nil {
		return nil, err
	}
	if n < 4096 || n > 64<<20 {
		return nil, fmt.Errorf("chunk size %d out of range [4K, 64M]", n)
	}
	switch kind {
	case "fixed":
		return Fixed{Size: int(n)}, nil
	case "fastcdc", "cdc":
		return NewFastCDC(int(n)), nil
	}
	return nil, fmt.Errorf("unknown chunker %q", kind)
}

// ParseSize parses sizes like 4096, 64K, 4M, 1G.
func ParseSize(s string) (int64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	mult := int64(1)
	switch {
	case strings.HasSuffix(s, "K"):
		mult, s = 1<<10, s[:len(s)-1]
	case strings.HasSuffix(s, "M"):
		mult, s = 1<<20, s[:len(s)-1]
	case strings.HasSuffix(s, "G"):
		mult, s = 1<<30, s[:len(s)-1]
	}
	var n int64
	if _, err := fmt.Sscanf(s, "%d", &n); err != nil {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	return n * mult, nil
}
