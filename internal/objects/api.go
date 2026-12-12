// Package objects is the content-addressed object layer between the
// filesystem engine and a Store. It provides tenant-scoped addressing,
// small-object packing, deduplication via a blob index, and a caching,
// coalescing, verifying reader.
package objects

import (
	"context"
	"fmt"
	"sync"
	"time"

	"agentfs/internal/core"
	"agentfs/internal/storage"
)

// Kind classifies an object for indexing and accounting.
type Kind uint8

const (
	KindChunk Kind = 1
	KindMeta  Kind = 2
	KindRoot  Kind = 3
)

// Location is the index entry of an existing object.
type Location struct {
	Ref  core.Ref
	Kind Kind
}

// Object is one standalone object to upload: Data is its stored frame.
type Object struct {
	Hash core.Hash
	Kind Kind
	Size uint32
	Data []byte
}

// API is the tenant-scoped object interface the engine consumes. It is
// implemented in-process (Direct) by the server and over RPC by clients, so
// that untrusted clients never hold object store credentials.
type API interface {
	// Lookup returns the locations of the hashes that already exist in the
	// deduplication domain and refreshes their GC protection ("touch").
	Lookup(ctx context.Context, hashes []core.Hash) (map[core.Hash]Location, error)
	// Put stores standalone objects and registers them.
	Put(ctx context.Context, objs []Object) error
	// PutPack stores a pack and registers every frame in it. The pack's
	// footer is authoritative; implementations verify every frame.
	PutPack(ctx context.Context, id core.Hash, data []byte) error
	// Get returns the stored frame of a standalone object.
	Get(ctx context.Context, h core.Hash) ([]byte, error)
	// GetPackRange returns up to n raw bytes of a pack starting at off.
	GetPackRange(ctx context.Context, pack core.Hash, off, n int64) ([]byte, error)
}

// Keys.
func ObjectKey(tenant string, h core.Hash) string {
	s := h.String()
	return "t/" + tenant + "/o/" + s[:2] + "/" + s
}

func PackKey(tenant string, id core.Hash) string {
	s := id.String()
	return "t/" + tenant + "/p/" + s[:2] + "/" + s
}

// TenantPrefix is the key prefix of all of a tenant's objects.
func TenantPrefix(tenant string) string { return "t/" + tenant + "/" }

// Index records object locations for deduplication and GC protection.
type Index interface {
	Lookup(ctx context.Context, tenant string, hashes []core.Hash) (map[core.Hash]Location, error)
	Register(ctx context.Context, tenant string, locs []Location) error
}

// Direct implements API over a Store and an Index. It is used in-process by
// the server and by tests.
type Direct struct {
	Store  storage.Store
	Index  Index
	Tenant string
	// Verify re-hashes uploaded objects; required when callers are
	// untrusted (RPC), optional for in-process callers.
	Verify bool
}

func (d *Direct) Lookup(ctx context.Context, hs []core.Hash) (map[core.Hash]Location, error) {
	return d.Index.Lookup(ctx, d.Tenant, hs)
}

func (d *Direct) Put(ctx context.Context, objs []Object) error {
	items := make([]storage.PutItem, len(objs))
	locs := make([]Location, len(objs))
	for i, o := range objs {
		if d.Verify {
			if _, err := core.UnframeVerify(o.Hash, o.Data, int(o.Size)); err != nil {
				return err
			}
		}
		items[i] = storage.PutItem{Key: ObjectKey(d.Tenant, o.Hash), Data: o.Data}
		locs[i] = Location{Kind: o.Kind, Ref: core.Ref{Hash: o.Hash, Size: o.Size, Stored: uint32(len(o.Data))}}
	}
	if err := storage.PutMany(ctx, d.Store, items, 32); err != nil {
		return err
	}
	// Register only after the bytes are durable: an index entry must never
	// point at a missing object.
	return d.Index.Register(ctx, d.Tenant, locs)
}

func (d *Direct) PutPack(ctx context.Context, id core.Hash, data []byte) error {
	entries, err := ParsePack(data)
	if err != nil {
		return err
	}
	locs := make([]Location, len(entries))
	for i, e := range entries {
		frame := data[e.Off : e.Off+uint64(e.Stored)]
		if d.Verify {
			if _, err := core.UnframeVerify(e.Hash, frame, int(e.Size)); err != nil {
				return fmt.Errorf("pack frame %d: %w", i, err)
			}
		}
		locs[i] = Location{Kind: e.Kind, Ref: core.Ref{Hash: e.Hash, Size: e.Size, Stored: e.Stored, Pack: id, Off: e.Off}}
	}
	if err := d.Store.Put(ctx, PackKey(d.Tenant, id), data); err != nil {
		return err
	}
	return d.Index.Register(ctx, d.Tenant, locs)
}

func (d *Direct) Get(ctx context.Context, h core.Hash) ([]byte, error) {
	return d.Store.Get(ctx, ObjectKey(d.Tenant, h))
}

func (d *Direct) GetPackRange(ctx context.Context, pack core.Hash, off, n int64) ([]byte, error) {
	return d.Store.GetRange(ctx, PackKey(d.Tenant, pack), off, n)
}

// MemIndex is an in-memory Index for tests and single-process use.
type MemIndex struct {
	mu   sync.Mutex
	locs map[string]map[core.Hash]memLoc
}

type memLoc struct {
	Location
	touched time.Time
}

func NewMemIndex() *MemIndex { return &MemIndex{locs: map[string]map[core.Hash]memLoc{}} }

func (m *MemIndex) Lookup(ctx context.Context, tenant string, hs []core.Hash) (map[core.Hash]Location, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[core.Hash]Location{}
	t := m.locs[tenant]
	now := time.Now()
	for _, h := range hs {
		if l, ok := t[h]; ok {
			l.touched = now
			t[h] = l
			out[h] = l.Location
		}
	}
	return out, nil
}

func (m *MemIndex) Register(ctx context.Context, tenant string, locs []Location) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.locs[tenant]
	if t == nil {
		t = map[core.Hash]memLoc{}
		m.locs[tenant] = t
	}
	now := time.Now()
	for _, l := range locs {
		if old, ok := t[l.Ref.Hash]; ok {
			old.touched = now
			t[l.Ref.Hash] = old
			continue
		}
		t[l.Ref.Hash] = memLoc{l, now}
	}
	return nil
}

// Len returns the number of indexed objects for a tenant.
func (m *MemIndex) Len(tenant string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.locs[tenant])
}
