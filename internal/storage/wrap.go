package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"agentfs/internal/obs"
)

// Metered wraps a Store with request, byte and latency metrics.
type Metered struct{ S Store }

func NewMetered(s Store) *Metered { return &Metered{S: s} }

func (m *Metered) Name() string { return m.S.Name() }

func (m *Metered) rec(ctx context.Context, op string, start time.Time, err error) {
	obs.ObjRequests.Add(ctx, op, 1)
	obs.ObjLatency.Since(ctx, op, start)
	if err != nil && !errors.Is(err, ErrNotFound) {
		obs.ObjErrors.Add(ctx, op, 1)
	}
}

func (m *Metered) Put(ctx context.Context, key string, data []byte) error {
	t := time.Now()
	err := m.S.Put(ctx, key, data)
	m.rec(ctx, "put", t, err)
	if err == nil {
		obs.ObjBytesOut.Add(ctx, "put", int64(len(data)))
	}
	return err
}

func (m *Metered) PutStream(ctx context.Context, key string, r io.Reader, size int64) error {
	t := time.Now()
	err := m.S.PutStream(ctx, key, r, size)
	m.rec(ctx, "put", t, err)
	if err == nil {
		obs.ObjBytesOut.Add(ctx, "put", size)
	}
	return err
}

func (m *Metered) Get(ctx context.Context, key string) ([]byte, error) {
	t := time.Now()
	b, err := m.S.Get(ctx, key)
	m.rec(ctx, "get", t, err)
	obs.ObjBytesIn.Add(ctx, "get", int64(len(b)))
	return b, err
}

func (m *Metered) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	t := time.Now()
	b, err := m.S.GetRange(ctx, key, off, n)
	m.rec(ctx, "get_range", t, err)
	obs.ObjBytesIn.Add(ctx, "get_range", int64(len(b)))
	return b, err
}

type countingReader struct {
	io.ReadCloser
	ctx context.Context
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	obs.ObjBytesIn.Add(c.ctx, "get_stream", int64(n))
	return n, err
}

func (m *Metered) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	t := time.Now()
	r, err := m.S.GetStream(ctx, key)
	m.rec(ctx, "get_stream", t, err)
	if err != nil {
		return nil, err
	}
	return &countingReader{r, ctx}, nil
}

func (m *Metered) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	t := time.Now()
	i, err := m.S.Stat(ctx, key)
	m.rec(ctx, "stat", t, err)
	return i, err
}

func (m *Metered) Delete(ctx context.Context, key string) error {
	t := time.Now()
	err := m.S.Delete(ctx, key)
	m.rec(ctx, "delete", t, err)
	return err
}

func (m *Metered) List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error {
	t := time.Now()
	err := m.S.List(ctx, prefix, fn)
	m.rec(ctx, "list", t, err)
	return err
}

// ErrInjected is returned by Faulty for injected failures.
var ErrInjected = errors.New("injected object storage fault")

// Faulty wraps a Store with controllable fault injection and latency. It is
// used by crash-consistency tests and to model remote object store latency
// in benchmarks over the local backend.
type Faulty struct {
	S Store

	mu sync.Mutex
	// FailPutAfter fails every Put after this many successful Puts (<0: off).
	failPutAfter int64
	puts         atomic.Int64
	// FailRate is the probability any operation fails.
	failRate float64
	rng      *rand.Rand
	// Latency is added to every request.
	latency time.Duration
	// Down makes every request fail.
	down atomic.Bool
	// PutHook, if set, runs before each Put and may return an error.
	PutHook func(key string) error
}

func NewFaulty(s Store) *Faulty {
	return &Faulty{S: s, failPutAfter: -1, rng: rand.New(rand.NewSource(1))}
}

func (f *Faulty) SetFailPutAfter(n int64) { f.mu.Lock(); f.failPutAfter = n; f.puts.Store(0); f.mu.Unlock() }
func (f *Faulty) SetFailRate(p float64)   { f.mu.Lock(); f.failRate = p; f.mu.Unlock() }
func (f *Faulty) SetLatency(d time.Duration) {
	f.mu.Lock()
	f.latency = d
	f.mu.Unlock()
}
func (f *Faulty) SetDown(v bool) { f.down.Store(v) }
func (f *Faulty) Name() string   { return f.S.Name() }

func (f *Faulty) pre(ctx context.Context, op string) error {
	f.mu.Lock()
	lat, rate := f.latency, f.failRate
	fail := rate > 0 && f.rng.Float64() < rate
	f.mu.Unlock()
	if lat > 0 {
		select {
		case <-time.After(lat):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if f.down.Load() || fail {
		return fmt.Errorf("%w (%s)", ErrInjected, op)
	}
	return nil
}

func (f *Faulty) prePut(ctx context.Context, key string) error {
	if err := f.pre(ctx, "put"); err != nil {
		return err
	}
	if f.PutHook != nil {
		if err := f.PutHook(key); err != nil {
			return err
		}
	}
	f.mu.Lock()
	limit := f.failPutAfter
	f.mu.Unlock()
	if limit >= 0 && f.puts.Add(1) > limit {
		return fmt.Errorf("%w (put limit)", ErrInjected)
	}
	return nil
}

func (f *Faulty) Put(ctx context.Context, key string, data []byte) error {
	if err := f.prePut(ctx, key); err != nil {
		return err
	}
	return f.S.Put(ctx, key, data)
}
func (f *Faulty) PutStream(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := f.prePut(ctx, key); err != nil {
		return err
	}
	return f.S.PutStream(ctx, key, r, size)
}
func (f *Faulty) Get(ctx context.Context, key string) ([]byte, error) {
	if err := f.pre(ctx, "get"); err != nil {
		return nil, err
	}
	return f.S.Get(ctx, key)
}
func (f *Faulty) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if err := f.pre(ctx, "get_range"); err != nil {
		return nil, err
	}
	return f.S.GetRange(ctx, key, off, n)
}
func (f *Faulty) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := f.pre(ctx, "get_stream"); err != nil {
		return nil, err
	}
	return f.S.GetStream(ctx, key)
}
func (f *Faulty) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	if err := f.pre(ctx, "stat"); err != nil {
		return ObjectInfo{}, err
	}
	return f.S.Stat(ctx, key)
}
func (f *Faulty) Delete(ctx context.Context, key string) error {
	if err := f.pre(ctx, "delete"); err != nil {
		return err
	}
	return f.S.Delete(ctx, key)
}
func (f *Faulty) List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error {
	if err := f.pre(ctx, "list"); err != nil {
		return err
	}
	return f.S.List(ctx, prefix, fn)
}
