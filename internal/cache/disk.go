package cache

import (
	"container/list"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"agentfs/internal/obs"
)

// Disk is a persistent, size-bounded LRU cache of immutable objects stored
// as files. It survives restarts: the index is rebuilt by scanning the
// directory (recency approximated by mtime). Callers are responsible for
// verifying content before Put; the cache never stores mutable data, so
// entries never need invalidation, only eviction.
//
// Keys are short strings such as "c/<hash>" and must not contain "..".
type Disk struct {
	dir string
	cap int64

	mu    sync.Mutex
	used  int64
	ll    *list.List
	items map[string]*list.Element
	// pending tracks keys being written so concurrent Puts don't race.
	pending map[string]bool
}

type diskEntry struct {
	key  string
	size int64
}

// ErrMiss is returned when a key is not cached.
var ErrMiss = errors.New("cache miss")

// OpenDisk opens (or creates) a disk cache at dir with capacity bytes.
func OpenDisk(dir string, capacity int64) (*Disk, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	d := &Disk{dir: dir, cap: capacity, ll: list.New(), items: map[string]*list.Element{}, pending: map[string]bool{}}
	type found struct {
		key  string
		size int64
		mt   time.Time
	}
	var all []found
	_ = filepath.WalkDir(dir, func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return nil
		}
		if strings.HasPrefix(e.Name(), ".tmp") {
			os.Remove(p)
			return nil
		}
		fi, err := e.Info()
		if err != nil {
			return nil
		}
		rel, _ := filepath.Rel(dir, p)
		all = append(all, found{filepath.ToSlash(rel), fi.Size(), fi.ModTime()})
		return nil
	})
	// Oldest at the back of the list.
	sort.Slice(all, func(i, j int) bool { return all[i].mt.After(all[j].mt) })
	for _, f := range all {
		d.items[f.key] = d.ll.PushBack(&diskEntry{f.key, f.size})
		d.used += f.size
	}
	obs.CacheBytes.Add(context.Background(), "disk", d.used)
	d.mu.Lock()
	d.evictLocked()
	d.mu.Unlock()
	return d, nil
}

func (d *Disk) path(key string) string {
	// Fan out by the first two characters after the type prefix.
	return filepath.Join(d.dir, filepath.FromSlash(key))
}

func (d *Disk) touch(key string) (int64, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	e, ok := d.items[key]
	if !ok {
		return 0, false
	}
	d.ll.MoveToFront(e)
	return e.Value.(*diskEntry).size, true
}

// Has reports whether key is cached (without counting a hit).
func (d *Disk) Has(key string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.items[key]
	return ok
}

// Get returns the whole cached value.
func (d *Disk) Get(key string) ([]byte, error) {
	if _, ok := d.touch(key); !ok {
		obs.CacheMisses.Add(context.Background(), "disk", 1)
		return nil, ErrMiss
	}
	b, err := os.ReadFile(d.path(key))
	if err != nil {
		d.Remove(key)
		obs.CacheMisses.Add(context.Background(), "disk", 1)
		return nil, ErrMiss
	}
	obs.CacheHits.Add(context.Background(), "disk", 1)
	return b, nil
}

// ReadAt reads len(p) bytes at off from a cached value, returning the
// number of bytes read (short at end of value).
func (d *Disk) ReadAt(key string, p []byte, off int64) (int, error) {
	if _, ok := d.touch(key); !ok {
		obs.CacheMisses.Add(context.Background(), "disk", 1)
		return 0, ErrMiss
	}
	f, err := os.Open(d.path(key))
	if err != nil {
		d.Remove(key)
		obs.CacheMisses.Add(context.Background(), "disk", 1)
		return 0, ErrMiss
	}
	defer f.Close()
	n, err := f.ReadAt(p, off)
	if err == io.EOF {
		err = nil
	}
	obs.CacheHits.Add(context.Background(), "disk", 1)
	return n, err
}

// Put stores a value. Values larger than the capacity are ignored.
func (d *Disk) Put(key string, data []byte) error {
	size := int64(len(data))
	if size > d.cap {
		return nil
	}
	d.mu.Lock()
	if _, ok := d.items[key]; ok || d.pending[key] {
		d.mu.Unlock()
		return nil
	}
	d.pending[key] = true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		delete(d.pending, key)
		d.mu.Unlock()
	}()

	p := d.path(key)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(p), ".tmp")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), p)
	}
	if err != nil {
		os.Remove(f.Name())
		return err
	}
	d.mu.Lock()
	d.items[key] = d.ll.PushFront(&diskEntry{key, size})
	d.used += size
	obs.CacheBytes.Add(context.Background(), "disk", size)
	d.evictLocked()
	d.mu.Unlock()
	return nil
}

func (d *Disk) evictLocked() {
	for d.used > d.cap && d.ll.Len() > 0 {
		e := d.ll.Back()
		ent := e.Value.(*diskEntry)
		d.ll.Remove(e)
		delete(d.items, ent.key)
		d.used -= ent.size
		obs.CacheBytes.Add(context.Background(), "disk", -ent.size)
		obs.CacheMisses.Add(context.Background(), "disk_evict", 1)
		// Readers holding an open descriptor keep reading the unlinked file.
		os.Remove(d.path(ent.key))
	}
}

// Remove deletes a key (e.g. after a failed integrity check).
func (d *Disk) Remove(key string) {
	d.mu.Lock()
	if e, ok := d.items[key]; ok {
		ent := e.Value.(*diskEntry)
		d.ll.Remove(e)
		delete(d.items, key)
		d.used -= ent.size
		obs.CacheBytes.Add(context.Background(), "disk", -ent.size)
	}
	d.mu.Unlock()
	os.Remove(d.path(key))
}

// Clear removes every entry.
func (d *Disk) Clear() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	obs.CacheBytes.Add(context.Background(), "disk", -d.used)
	d.ll.Init()
	d.items = map[string]*list.Element{}
	d.used = 0
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		os.RemoveAll(filepath.Join(d.dir, e.Name()))
	}
	return nil
}

// Stats reports occupancy.
type DiskStats struct {
	Dir      string `json:"dir"`
	Capacity int64  `json:"capacity_bytes"`
	Used     int64  `json:"used_bytes"`
	Entries  int    `json:"entries"`
}

func (d *Disk) Stats() DiskStats {
	d.mu.Lock()
	defer d.mu.Unlock()
	return DiskStats{Dir: d.dir, Capacity: d.cap, Used: d.used, Entries: len(d.items)}
}

// Keys returns all cached keys with a prefix (for scrubbing).
func (d *Disk) Keys(prefix string) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []string
	for k := range d.items {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out
}
