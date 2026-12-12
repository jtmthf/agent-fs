package objects

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"time"

	"golang.org/x/sync/singleflight"

	"agentfs/internal/cache"
	"agentfs/internal/core"
	"agentfs/internal/obs"
)

// ReaderConfig tunes the caching reader.
type ReaderConfig struct {
	MemBytes     int64 // in-memory logical object cache
	SegmentBytes int64 // pack read coalescing window; 0 = exact range reads
	SegMemBytes  int64 // in-memory pack segment cache
	Prefetchers  int   // concurrent background fetches
	VerifyDisk   bool  // re-verify whole objects read from the disk cache
}

func DefaultReaderConfig() ReaderConfig {
	return ReaderConfig{MemBytes: 256 << 20, SegmentBytes: 1 << 20, SegMemBytes: 64 << 20, Prefetchers: 16, VerifyDisk: false}
}

// Reader fetches and caches immutable objects. Because objects are
// immutable and verified against their address, cached copies never need
// invalidation: only eviction.
type Reader struct {
	api  API
	disk *cache.Disk // optional
	cfg  ReaderConfig
	mem  *cache.LRU[core.Hash, []byte]
	seg  *cache.LRU[segKey, []byte]
	sf   singleflight.Group
	pf   chan struct{}
}

type segKey struct {
	pack core.Hash
	idx  int64
}

var seed = maphash.MakeSeed()

func hashKey(h core.Hash) uint64 { return binary.LittleEndian.Uint64(h[:8]) }

func NewReader(api API, disk *cache.Disk, cfg ReaderConfig) *Reader {
	if cfg.Prefetchers <= 0 {
		cfg.Prefetchers = 16
	}
	return &Reader{
		api:  api,
		disk: disk,
		cfg:  cfg,
		mem:  cache.NewLRU[core.Hash, []byte]("mem_objects", cfg.MemBytes, 32, hashKey, func(b []byte) int64 { return int64(len(b)) + 64 }),
		seg: cache.NewLRU[segKey, []byte]("mem_segments", cfg.SegMemBytes, 16,
			func(k segKey) uint64 { return hashKey(k.pack) ^ uint64(k.idx)*0x9e3779b97f4a7c15 },
			func(b []byte) int64 { return int64(len(b)) + 64 }),
		pf: make(chan struct{}, cfg.Prefetchers),
	}
}

func (r *Reader) API() API          { return r.api }
func (r *Reader) Disk() *cache.Disk { return r.disk }

func diskKey(ref core.Ref, kind Kind) string {
	s := ref.Hash.String()
	switch {
	case kind == KindMeta || kind == KindRoot:
		return "m/" + s[:2] + "/" + s
	case !ref.Packed():
		return "c/" + s[:2] + "/" + s
	}
	return "" // packed chunks are cached as raw pack segments
}

// Load returns the logical bytes of the object at ref.
func (r *Reader) Load(ctx context.Context, ref core.Ref, kind Kind) ([]byte, error) {
	if b, ok := r.mem.Get(ref.Hash); ok {
		return b, nil
	}
	dk := diskKey(ref, kind)
	if dk != "" && r.disk != nil {
		if b, err := r.disk.Get(dk); err == nil {
			if r.cfg.VerifyDisk || kind != KindChunk {
				if err := core.Verify(ref.Hash, b); err != nil {
					r.disk.Remove(dk)
					goto fetch
				}
			}
			r.mem.Add(ref.Hash, b)
			return b, nil
		}
	}
fetch:
	v, err, _ := r.sf.Do(ref.Hash.String(), func() (any, error) {
		stored, err := r.fetchStored(ctx, ref)
		if err != nil {
			return nil, err
		}
		b, err := core.UnframeVerify(ref.Hash, stored, int(ref.Size))
		if err != nil {
			return nil, err
		}
		if kind == KindChunk {
			obs.DataBytes.Add(ctx, "physical_read", int64(len(stored)))
		}
		if dk != "" && r.disk != nil {
			_ = r.disk.Put(dk, b)
		}
		r.mem.Add(ref.Hash, b)
		return b, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]byte), nil
}

// ReadAt copies bytes [off, off+len(p)) of a chunk into p. For standalone
// chunks resident in the disk cache it reads only the requested range.
func (r *Reader) ReadAt(ctx context.Context, ref core.Ref, p []byte, off int64) (int, error) {
	if off >= int64(ref.Size) {
		return 0, nil
	}
	if b, ok := r.mem.Get(ref.Hash); ok {
		return copy(p, b[off:]), nil
	}
	if !ref.Packed() && r.disk != nil {
		dk := diskKey(ref, KindChunk)
		if r.disk.Has(dk) {
			want := p
			if rem := int64(ref.Size) - off; int64(len(want)) > rem {
				want = want[:rem]
			}
			if n, err := r.disk.ReadAt(dk, want, off); err == nil && n == len(want) {
				return n, nil
			}
		}
	}
	b, err := r.Load(ctx, ref, KindChunk)
	if err != nil {
		return 0, err
	}
	return copy(p, b[off:]), nil
}

func (r *Reader) fetchStored(ctx context.Context, ref core.Ref) ([]byte, error) {
	if !ref.Packed() {
		return r.api.Get(ctx, ref.Hash)
	}
	if r.cfg.SegmentBytes <= 0 {
		return r.api.GetPackRange(ctx, ref.Pack, int64(ref.Off), int64(ref.Stored))
	}
	ss := r.cfg.SegmentBytes
	start, end := int64(ref.Off), int64(ref.Off)+int64(ref.Stored)
	out := make([]byte, 0, ref.Stored)
	for idx := start / ss; idx*ss < end; idx++ {
		seg, err := r.segment(ctx, ref.Pack, idx)
		if err != nil {
			return nil, err
		}
		lo, hi := max(start-idx*ss, 0), min(end-idx*ss, int64(len(seg)))
		if lo > hi {
			return nil, fmt.Errorf("pack %s segment %d too short", ref.Pack.Short(), idx)
		}
		out = append(out, seg[lo:hi]...)
	}
	if len(out) != int(ref.Stored) {
		return nil, fmt.Errorf("pack %s: short frame read", ref.Pack.Short())
	}
	return out, nil
}

// segment returns raw pack bytes [idx*S, (idx+1)*S), fetching the whole
// window once so neighbouring small objects are served without requests.
func (r *Reader) segment(ctx context.Context, pack core.Hash, idx int64) ([]byte, error) {
	k := segKey{pack, idx}
	if b, ok := r.seg.Get(k); ok {
		return b, nil
	}
	ps := pack.String()
	dk := fmt.Sprintf("s/%s/%s.%d", ps[:2], ps, idx)
	if r.disk != nil {
		if b, err := r.disk.Get(dk); err == nil {
			r.seg.Add(k, b)
			return b, nil
		}
	}
	v, err, _ := r.sf.Do(dk, func() (any, error) {
		b, err := r.api.GetPackRange(ctx, pack, idx*r.cfg.SegmentBytes, r.cfg.SegmentBytes)
		if err != nil {
			return nil, err
		}
		obs.DataBytes.Add(ctx, "physical_read_segment", int64(len(b)))
		if r.disk != nil {
			_ = r.disk.Put(dk, b)
		}
		r.seg.Add(k, b)
		return b, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]byte), nil
}

// Cached reports whether an object is resident in memory or on disk.
func (r *Reader) Cached(ref core.Ref, kind Kind) bool {
	if _, ok := r.mem.Get(ref.Hash); ok {
		return true
	}
	if dk := diskKey(ref, kind); dk != "" && r.disk != nil {
		return r.disk.Has(dk)
	}
	return false
}

// Prefetch loads refs in the background with bounded concurrency. It never
// blocks the caller; if all prefetch slots are busy the request is dropped.
func (r *Reader) Prefetch(refs []core.Ref, kind Kind) {
	for _, ref := range refs {
		ref := ref
		if r.Cached(ref, kind) {
			continue
		}
		select {
		case r.pf <- struct{}{}:
			go func() {
				defer func() { <-r.pf }()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				_, _ = r.Load(ctx, ref, kind)
			}()
		default:
			obs.CacheMisses.Add(context.Background(), "prefetch_dropped", 1)
		}
	}
}

// PurgeMemory drops the in-memory caches.
func (r *Reader) PurgeMemory() {
	r.mem.Purge()
	r.seg.Purge()
}

// MemUsed reports in-memory cache occupancy.
func (r *Reader) MemUsed() int64 { return r.mem.Used() + r.seg.Used() }
