package objects

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"

	"agentfs/internal/core"
)

// Pack layout:
//
//	frame_0 ... frame_n-1                  stored frames (flag byte + payload)
//	index:  uvarint count, then per entry: hash[32] kind uvarint(size) uvarint(stored) uvarint(off)
//	uint32  index length (little endian)
//	"AFSPACK1"
//
// Packs are named by a random ID rather than by content hash so that a
// writer knows every frame's final location while still appending. The
// frames inside are content-addressed and verified individually.
const packMagic = "AFSPACK1"

// PackEntry describes one frame of a pack.
type PackEntry struct {
	Hash   core.Hash
	Kind   Kind
	Size   uint32
	Stored uint32
	Off    uint64
}

var ErrBadPack = errors.New("malformed pack")

// NewPackID returns a random pack identifier.
func NewPackID() core.Hash {
	var h core.Hash
	if _, err := rand.Read(h[:]); err != nil {
		panic(err)
	}
	return h
}

// PackBuilder accumulates frames into a pack.
type PackBuilder struct {
	ID      core.Hash
	buf     []byte
	entries []PackEntry
}

func NewPackBuilder(capHint int) *PackBuilder {
	return &PackBuilder{ID: NewPackID(), buf: make([]byte, 0, capHint)}
}

// Add appends a stored frame and returns its location.
func (p *PackBuilder) Add(h core.Hash, kind Kind, size uint32, frame []byte) core.Ref {
	off := uint64(len(p.buf))
	p.buf = append(p.buf, frame...)
	e := PackEntry{Hash: h, Kind: kind, Size: size, Stored: uint32(len(frame)), Off: off}
	p.entries = append(p.entries, e)
	return core.Ref{Hash: h, Size: size, Stored: e.Stored, Pack: p.ID, Off: off}
}

func (p *PackBuilder) Len() int             { return len(p.buf) }
func (p *PackBuilder) Count() int           { return len(p.entries) }
func (p *PackBuilder) Entries() []PackEntry { return p.entries }

// Finish appends the index and trailer and returns the pack bytes.
func (p *PackBuilder) Finish() []byte {
	start := len(p.buf)
	b := binary.AppendUvarint(p.buf, uint64(len(p.entries)))
	for _, e := range p.entries {
		b = append(b, e.Hash[:]...)
		b = binary.AppendUvarint(b, uint64(e.Kind))
		b = binary.AppendUvarint(b, uint64(e.Size))
		b = binary.AppendUvarint(b, uint64(e.Stored))
		b = binary.AppendUvarint(b, e.Off)
	}
	b = binary.LittleEndian.AppendUint32(b, uint32(len(b)-start))
	b = append(b, packMagic...)
	p.buf = b
	return b
}

// ParsePack validates a pack and returns its index.
func ParsePack(data []byte) ([]PackEntry, error) {
	if len(data) < 12 || string(data[len(data)-8:]) != packMagic {
		return nil, ErrBadPack
	}
	ilen := int(binary.LittleEndian.Uint32(data[len(data)-12:]))
	istart := len(data) - 12 - ilen
	if istart < 0 {
		return nil, ErrBadPack
	}
	idx := data[istart : len(data)-12]
	n, k := binary.Uvarint(idx)
	if k <= 0 || n > uint64(len(idx)) {
		return nil, ErrBadPack
	}
	idx = idx[k:]
	out := make([]PackEntry, 0, n)
	var next uint64
	for i := uint64(0); i < n; i++ {
		if len(idx) < core.HashSize {
			return nil, ErrBadPack
		}
		var e PackEntry
		copy(e.Hash[:], idx[:core.HashSize])
		idx = idx[core.HashSize:]
		vals := [4]uint64{}
		for j := range vals {
			v, k := binary.Uvarint(idx)
			if k <= 0 {
				return nil, ErrBadPack
			}
			vals[j] = v
			idx = idx[k:]
		}
		e.Kind, e.Size, e.Stored, e.Off = Kind(vals[0]), uint32(vals[1]), uint32(vals[2]), vals[3]
		// Frames must be contiguous, in order, and inside the data region.
		if e.Off != next || e.Off+uint64(e.Stored) > uint64(istart) || e.Stored == 0 {
			return nil, fmt.Errorf("%w: frame %d out of bounds", ErrBadPack, i)
		}
		next = e.Off + uint64(e.Stored)
		out = append(out, e)
	}
	if next != uint64(istart) {
		return nil, fmt.Errorf("%w: gap before index", ErrBadPack)
	}
	return out, nil
}
