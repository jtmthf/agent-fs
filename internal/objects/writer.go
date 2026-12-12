package objects

import (
	"context"
	"sync"

	"golang.org/x/sync/errgroup"

	"agentfs/internal/core"
	"agentfs/internal/obs"
)

// WriterConfig tunes object uploads.
type WriterConfig struct {
	Compress bool
	// PackThreshold: objects whose stored frame is smaller than this are
	// packed. 0 disables packing (every object is standalone).
	PackThreshold int
	// PackTarget is the size at which a pack is sealed and uploaded.
	PackTarget int
	// Concurrency bounds parallel uploads.
	Concurrency int
	// BatchObjects groups standalone objects per Put call (amortises RPCs).
	BatchObjects int
	// BatchBytes bounds the bytes per standalone Put call.
	BatchBytes int
}

func DefaultWriterConfig() WriterConfig {
	return WriterConfig{Compress: true, PackThreshold: 256 << 10, PackTarget: 8 << 20, Concurrency: 16, BatchObjects: 64, BatchBytes: 16 << 20}
}

// Writer uploads objects for one commit. It deduplicates within the commit
// and against the index (via Lookup), packs small objects, and pipelines
// uploads in the background. Flush waits for everything to be durable.
//
// A Writer is safe for concurrent use.
type Writer struct {
	api API
	cfg WriterConfig

	mu      sync.Mutex
	known   map[core.Hash]core.Ref // already stored or queued in this session
	pack    *PackBuilder
	batch   []Object
	batchSz int
	g       *errgroup.Group
	gctx    context.Context
	sem     chan struct{}
	stats   WriteStats
}

// WriteStats summarises a commit's object traffic.
type WriteStats struct {
	Objects       int   `json:"objects"`
	Packs         int   `json:"packs"`
	Puts          int   `json:"puts"`
	LogicalBytes  int64 `json:"logical_bytes"`
	StoredBytes   int64 `json:"stored_bytes"`
	DedupHits     int   `json:"dedup_hits"`
	DedupBytes    int64 `json:"dedup_bytes"`
}

func NewWriter(ctx context.Context, api API, cfg WriterConfig) *Writer {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 16
	}
	if cfg.PackTarget <= 0 {
		cfg.PackTarget = 8 << 20
	}
	if cfg.BatchObjects <= 0 {
		cfg.BatchObjects = 64
	}
	if cfg.BatchBytes <= 0 {
		cfg.BatchBytes = 16 << 20
	}
	g, gctx := errgroup.WithContext(ctx)
	return &Writer{api: api, cfg: cfg, known: map[core.Hash]core.Ref{}, g: g, gctx: gctx, sem: make(chan struct{}, cfg.Concurrency)}
}

// Lookup resolves which of hashes already exist (in this session or the
// index). Existing objects are touched for GC protection.
func (w *Writer) Lookup(ctx context.Context, hashes []core.Hash) (map[core.Hash]core.Ref, error) {
	out := map[core.Hash]core.Ref{}
	var ask []core.Hash
	w.mu.Lock()
	for _, h := range hashes {
		if r, ok := w.known[h]; ok {
			out[h] = r
		} else {
			ask = append(ask, h)
		}
	}
	w.mu.Unlock()
	const batch = 2000
	for len(ask) > 0 {
		n := min(batch, len(ask))
		got, err := w.api.Lookup(ctx, ask[:n])
		if err != nil {
			return nil, err
		}
		w.mu.Lock()
		for h, l := range got {
			w.known[h] = l.Ref
			out[h] = l.Ref
		}
		w.mu.Unlock()
		ask = ask[n:]
	}
	return out, nil
}

// Known returns the ref of an object already stored or queued.
func (w *Writer) Known(h core.Hash) (core.Ref, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	r, ok := w.known[h]
	return r, ok
}

// MarkDedup records that an existing object was reused (for stats).
func (w *Writer) MarkDedup(size int64) {
	w.mu.Lock()
	w.stats.DedupHits++
	w.stats.DedupBytes += size
	w.mu.Unlock()
	obs.DataBytes.Add(context.Background(), "dedup_saved", size)
}

// Add queues logical bytes for upload (if not already known) and returns
// the object's final location. The bytes are durable only after Flush.
func (w *Writer) Add(h core.Hash, kind Kind, logical []byte) core.Ref {
	w.mu.Lock()
	if r, ok := w.known[h]; ok {
		w.mu.Unlock()
		return r
	}
	w.mu.Unlock()

	frame := core.Frame(logical, w.cfg.Compress && kind != KindRoot)

	w.mu.Lock()
	defer w.mu.Unlock()
	if r, ok := w.known[h]; ok { // raced with another Add
		return r
	}
	w.stats.Objects++
	w.stats.LogicalBytes += int64(len(logical))
	w.stats.StoredBytes += int64(len(frame))
	if kind == KindChunk {
		obs.DataBytes.Add(context.Background(), "logical_written", int64(len(logical)))
		obs.DataBytes.Add(context.Background(), "physical_written", int64(len(frame)))
	}
	var ref core.Ref
	if kind != KindRoot && w.cfg.PackThreshold > 0 && len(frame) < w.cfg.PackThreshold {
		if w.pack == nil {
			w.pack = NewPackBuilder(w.cfg.PackTarget + w.cfg.PackThreshold)
		}
		ref = w.pack.Add(h, kind, uint32(len(logical)), frame)
		if w.pack.Len() >= w.cfg.PackTarget {
			w.sealPackLocked()
		}
	} else {
		ref = core.Ref{Hash: h, Size: uint32(len(logical)), Stored: uint32(len(frame))}
		w.batch = append(w.batch, Object{Hash: h, Kind: kind, Size: uint32(len(logical)), Data: frame})
		w.batchSz += len(frame)
		if len(w.batch) >= w.cfg.BatchObjects || w.batchSz >= w.cfg.BatchBytes {
			w.sealBatchLocked()
		}
	}
	w.known[h] = ref
	return ref
}

// AddMeta encodes nothing itself: it hashes and queues a metadata object.
func (w *Writer) AddMeta(logical []byte) core.Ref {
	return w.Add(core.Sum(logical), KindMeta, logical)
}

func (w *Writer) sealPackLocked() {
	p := w.pack
	w.pack = nil
	if p == nil || p.Count() == 0 {
		return
	}
	w.stats.Packs++
	w.stats.Puts++
	data := p.Finish()
	w.spawn(func(ctx context.Context) error { return w.api.PutPack(ctx, p.ID, data) })
}

func (w *Writer) sealBatchLocked() {
	b := w.batch
	w.batch, w.batchSz = nil, 0
	if len(b) == 0 {
		return
	}
	w.stats.Puts += len(b)
	w.spawn(func(ctx context.Context) error { return w.api.Put(ctx, b) })
}

// spawn runs an upload with bounded concurrency. Called with w.mu held; the
// semaphore acquire may block (back-pressure) so it happens in a goroutine
// that the errgroup tracks.
func (w *Writer) spawn(fn func(context.Context) error) {
	w.g.Go(func() error {
		select {
		case w.sem <- struct{}{}:
		case <-w.gctx.Done():
			return w.gctx.Err()
		}
		defer func() { <-w.sem }()
		return fn(w.gctx)
	})
}

// Flush seals partial packs and batches and waits until every queued object
// is durable. After Flush returns nil the Writer must not be reused.
func (w *Writer) Flush() (WriteStats, error) {
	w.mu.Lock()
	w.sealPackLocked()
	w.sealBatchLocked()
	w.mu.Unlock()
	err := w.g.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats, err
}
