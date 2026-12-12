// Package storage defines the backend-independent object storage interface
// used for all durable, immutable data, plus generic helpers for batching,
// metrics and fault injection.
package storage

import (
	"context"
	"errors"
	"io"
	"time"

	"golang.org/x/sync/errgroup"
)

// ErrNotFound is returned when an object does not exist.
var ErrNotFound = errors.New("object not found")

// ObjectInfo describes a stored object.
type ObjectInfo struct {
	Key      string
	Size     int64
	Modified time.Time
}

// Store is a flat namespace of immutable objects. Implementations must make
// Put durable before returning (read-after-write consistency for new keys).
// Objects are never overwritten with different contents by agentfs; Put of
// an existing key with identical bytes must succeed.
type Store interface {
	Put(ctx context.Context, key string, data []byte) error
	// PutStream uploads size bytes from r.
	PutStream(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string) ([]byte, error)
	// GetRange returns up to length bytes starting at off; the result is
	// short only if the object ends before off+length.
	GetRange(ctx context.Context, key string, off, length int64) ([]byte, error)
	// GetStream opens a reader for the whole object.
	GetStream(ctx context.Context, key string) (io.ReadCloser, error)
	Stat(ctx context.Context, key string) (ObjectInfo, error)
	Delete(ctx context.Context, key string) error
	// List calls fn for every object whose key has the given prefix.
	List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error
	// Name identifies the backend in metrics and logs.
	Name() string
}

// Exists reports whether key exists.
func Exists(ctx context.Context, s Store, key string) (bool, error) {
	_, err := s.Stat(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// PutItem is one object of a batch upload.
type PutItem struct {
	Key  string
	Data []byte
}

// PutMany uploads items with bounded concurrency. Either every item is
// durable when it returns nil, or an error is returned.
func PutMany(ctx context.Context, s Store, items []PutItem, concurrency int) error {
	if concurrency <= 0 {
		concurrency = 16
	}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)
	for i := range items {
		it := items[i]
		g.Go(func() error { return s.Put(ctx, it.Key, it.Data) })
	}
	return g.Wait()
}

// ExistsMany checks keys concurrently, returning a parallel slice.
func ExistsMany(ctx context.Context, s Store, keys []string, concurrency int) ([]bool, error) {
	if concurrency <= 0 {
		concurrency = 16
	}
	out := make([]bool, len(keys))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)
	for i := range keys {
		i := i
		g.Go(func() error {
			ok, err := Exists(ctx, s, keys[i])
			out[i] = ok
			return err
		})
	}
	return out, g.Wait()
}

// DeleteMany deletes keys concurrently; missing keys are not an error.
func DeleteMany(ctx context.Context, s Store, keys []string, concurrency int) error {
	if concurrency <= 0 {
		concurrency = 16
	}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)
	for _, k := range keys {
		k := k
		g.Go(func() error {
			if err := s.Delete(ctx, k); err != nil && !errors.Is(err, ErrNotFound) {
				return err
			}
			return nil
		})
	}
	return g.Wait()
}
