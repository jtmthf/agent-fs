package core

import (
	"fmt"

	"github.com/klauspost/compress/zstd"
)

// Stored objects (and frames inside packs) are a one-byte compression flag
// followed by the payload. The address always covers the logical,
// uncompressed bytes so deduplication is independent of compression.
const (
	FrameRaw  byte = 0
	FrameZstd byte = 1
)

var (
	zenc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	zdec, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(256<<20))
)

// minCompressGain is the fraction of bytes compression must save for the
// compressed form to be kept.
const minCompressGain = 0.08

// Frame encodes logical bytes into their stored form, compressing them if
// compress is set and compression is worthwhile.
func Frame(logical []byte, compress bool) []byte {
	if compress && len(logical) >= 128 {
		out := make([]byte, 1, len(logical)/2+16)
		out[0] = FrameZstd
		out = zenc.EncodeAll(logical, out)
		if float64(len(out)) < float64(len(logical))*(1-minCompressGain) {
			return out
		}
	}
	out := make([]byte, len(logical)+1)
	out[0] = FrameRaw
	copy(out[1:], logical)
	return out
}

// Unframe decodes a stored frame back into logical bytes. sizeHint, when
// known, bounds and preallocates the output.
func Unframe(stored []byte, sizeHint int) ([]byte, error) {
	if len(stored) == 0 {
		return nil, fmt.Errorf("%w: empty frame", ErrCorrupt)
	}
	switch stored[0] {
	case FrameRaw:
		return stored[1:], nil
	case FrameZstd:
		var dst []byte
		if sizeHint > 0 {
			dst = make([]byte, 0, sizeHint)
		}
		out, err := zdec.DecodeAll(stored[1:], dst)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: unknown frame type %d", ErrCorrupt, stored[0])
}

// UnframeVerify decodes a stored frame and verifies it against h.
func UnframeVerify(h Hash, stored []byte, sizeHint int) ([]byte, error) {
	b, err := Unframe(stored, sizeHint)
	if err != nil {
		return nil, err
	}
	if err := Verify(h, b); err != nil {
		return nil, err
	}
	return b, nil
}
