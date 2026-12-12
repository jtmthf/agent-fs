// Package cache implements the client-side cache hierarchy: a byte-bounded
// in-memory LRU and a persistent, size-bounded disk cache for immutable
// objects.
package cache

import (
	"container/list"
	"context"
	"sync"

	"agentfs/internal/obs"
)

// LRU is a concurrency-safe LRU bounded by total cost (usually bytes).
// It is sharded to reduce lock contention under parallel FUSE requests.
type LRU[K comparable, V any] struct {
	name   string
	shards []*lruShard[K, V]
	hash   func(K) uint64
	cost   func(V) int64
}

type lruShard[K comparable, V any] struct {
	mu    sync.Mutex
	cap   int64
	used  int64
	ll    *list.List
	items map[K]*list.Element
}

type lruEntry[K comparable, V any] struct {
	k    K
	v    V
	cost int64
}

// NewLRU creates an LRU with the given total capacity split over shards.
func NewLRU[K comparable, V any](name string, capacity int64, shards int, hash func(K) uint64, cost func(V) int64) *LRU[K, V] {
	if shards <= 0 {
		shards = 16
	}
	l := &LRU[K, V]{name: name, hash: hash, cost: cost}
	for i := 0; i < shards; i++ {
		l.shards = append(l.shards, &lruShard[K, V]{cap: capacity / int64(shards), ll: list.New(), items: map[K]*list.Element{}})
	}
	return l
}

func (l *LRU[K, V]) shard(k K) *lruShard[K, V] {
	return l.shards[l.hash(k)%uint64(len(l.shards))]
}

// Get returns the cached value and records a hit or miss.
func (l *LRU[K, V]) Get(k K) (V, bool) {
	s := l.shard(k)
	s.mu.Lock()
	if e, ok := s.items[k]; ok {
		s.ll.MoveToFront(e)
		v := e.Value.(*lruEntry[K, V]).v
		s.mu.Unlock()
		obs.CacheHits.Add(context.Background(), l.name, 1)
		return v, true
	}
	s.mu.Unlock()
	obs.CacheMisses.Add(context.Background(), l.name, 1)
	var zero V
	return zero, false
}

// Add inserts or replaces a value, evicting least-recently-used entries.
func (l *LRU[K, V]) Add(k K, v V) {
	c := l.cost(v)
	s := l.shard(k)
	if c > s.cap {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delta := c
	if e, ok := s.items[k]; ok {
		old := e.Value.(*lruEntry[K, V])
		delta -= old.cost
		s.used -= old.cost
		old.v, old.cost = v, c
		s.used += c
		s.ll.MoveToFront(e)
	} else {
		s.items[k] = s.ll.PushFront(&lruEntry[K, V]{k: k, v: v, cost: c})
		s.used += c
	}
	for s.used > s.cap && s.ll.Len() > 0 {
		e := s.ll.Back()
		ent := e.Value.(*lruEntry[K, V])
		s.ll.Remove(e)
		delete(s.items, ent.k)
		s.used -= ent.cost
		delta -= ent.cost
	}
	obs.CacheBytes.Add(context.Background(), l.name, delta)
}

// Remove drops a key.
func (l *LRU[K, V]) Remove(k K) {
	s := l.shard(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.items[k]; ok {
		ent := e.Value.(*lruEntry[K, V])
		s.ll.Remove(e)
		delete(s.items, k)
		s.used -= ent.cost
		obs.CacheBytes.Add(context.Background(), l.name, -ent.cost)
	}
}

// Purge empties the cache.
func (l *LRU[K, V]) Purge() {
	for _, s := range l.shards {
		s.mu.Lock()
		obs.CacheBytes.Add(context.Background(), l.name, -s.used)
		s.ll.Init()
		s.items = map[K]*list.Element{}
		s.used = 0
		s.mu.Unlock()
	}
}

// Used returns the total cost currently held.
func (l *LRU[K, V]) Used() int64 {
	var n int64
	for _, s := range l.shards {
		s.mu.Lock()
		n += s.used
		s.mu.Unlock()
	}
	return n
}
