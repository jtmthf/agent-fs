// Package obs provides metrics, tracing and logging for agentfs.
//
// Every metric is recorded twice: into an OpenTelemetry instrument (exported
// via Prometheus at /metrics and optionally pushed over OTLP) and into a
// cheap in-process atomic so that benchmarks and the CLI can read exact
// values without scraping.
package obs

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

const scope = "agentfs"

var (
	meter  = otel.Meter(scope)
	Tracer = otel.Tracer(scope)
)

// Setup installs the global meter and tracer providers and a JSON logger.
// It returns an http.Handler serving Prometheus metrics and a shutdown func.
// Traces are exported over OTLP/HTTP when OTEL_EXPORTER_OTLP_ENDPOINT is set.
func Setup(ctx context.Context, service string) (http.Handler, func(context.Context) error, error) {
	res := resource.NewWithAttributes(semconv.SchemaURL, semconv.ServiceName(service))
	reg := prometheus.NewRegistry()
	exp, err := otelprom.New(otelprom.WithRegisterer(reg))
	if err != nil {
		return nil, nil, err
	}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(exp), sdkmetric.WithResource(res),
		sdkmetric.WithView(sdkmetric.NewView(
			sdkmetric.Instrument{Kind: sdkmetric.InstrumentKindHistogram},
			sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
				Boundaries: []float64{0.00001, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
			}},
		)))
	otel.SetMeterProvider(mp)
	shutdowns := []func(context.Context) error{mp.Shutdown}

	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		te, err := otlptracehttp.New(ctx)
		if err != nil {
			return nil, nil, err
		}
		tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(te), sdktrace.WithResource(res))
		otel.SetTracerProvider(tp)
		shutdowns = append(shutdowns, tp.Shutdown)
	}
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))

	level := slog.LevelInfo
	if os.Getenv("AGENTFS_DEBUG") != "" {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})).With("service", service))

	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{}), func(ctx context.Context) error {
		var first error
		for _, s := range shutdowns {
			if err := s(ctx); err != nil && first == nil {
				first = err
			}
		}
		return first
	}, nil
}

// Counter is a monotonically increasing value keyed by a label set.
type Counter struct {
	name string
	inst metric.Int64Counter
	mu   sync.Mutex
	vals map[string]*atomic.Int64
}

var (
	regMu    sync.Mutex
	counters = map[string]*Counter{}
	hists    = map[string]*Histogram{}
	gauges   = map[string]*Gauge{}
)

// NewCounter returns the counter with the given name, creating it once.
func NewCounter(name, desc string) *Counter {
	regMu.Lock()
	defer regMu.Unlock()
	if c, ok := counters[name]; ok {
		return c
	}
	inst, _ := meter.Int64Counter(name, metric.WithDescription(desc))
	c := &Counter{name: name, inst: inst, vals: map[string]*atomic.Int64{}}
	counters[name] = c
	return c
}

func (c *Counter) cell(label string) *atomic.Int64 {
	c.mu.Lock()
	v, ok := c.vals[label]
	if !ok {
		v = new(atomic.Int64)
		c.vals[label] = v
	}
	c.mu.Unlock()
	return v
}

// Add increments the counter for a single "kind" label value.
func (c *Counter) Add(ctx context.Context, label string, n int64) {
	if n == 0 {
		return
	}
	c.cell(label).Add(n)
	c.inst.Add(ctx, n, metric.WithAttributes(attribute.String("kind", label)))
}

// Get returns the in-process value for a label.
func (c *Counter) Get(label string) int64 { return c.cell(label).Load() }

// Histogram records latency distributions (seconds).
type Histogram struct {
	name string
	inst metric.Float64Histogram
	mu   sync.Mutex
	vals map[string]*samples
}

// samples keeps a bounded reservoir for in-process percentile estimates.
type samples struct {
	n   int64
	sum float64
	buf []float64
}

const reservoir = 8192

func NewHistogram(name, desc string) *Histogram {
	regMu.Lock()
	defer regMu.Unlock()
	if h, ok := hists[name]; ok {
		return h
	}
	inst, _ := meter.Float64Histogram(name, metric.WithDescription(desc), metric.WithUnit("s"))
	h := &Histogram{name: name, inst: inst, vals: map[string]*samples{}}
	hists[name] = h
	return h
}

// Observe records a duration for a label.
func (h *Histogram) Observe(ctx context.Context, label string, d time.Duration) {
	s := d.Seconds()
	h.inst.Record(ctx, s, metric.WithAttributes(attribute.String("op", label)))
	h.mu.Lock()
	v, ok := h.vals[label]
	if !ok {
		v = &samples{}
		h.vals[label] = v
	}
	v.n++
	v.sum += s
	if len(v.buf) < reservoir {
		v.buf = append(v.buf, s)
	} else {
		// Deterministic reservoir replacement keeps the sample representative.
		v.buf[v.n%reservoir] = s
	}
	h.mu.Unlock()
}

// Since is a convenience wrapper: defer h.Since(ctx, "op", time.Now()).
func (h *Histogram) Since(ctx context.Context, label string, start time.Time) {
	h.Observe(ctx, label, time.Since(start))
}

// Summary is a percentile summary in seconds.
type Summary struct {
	Count int64   `json:"count"`
	Mean  float64 `json:"mean"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
}

// Summaries returns per-label summaries.
func (h *Histogram) Summaries() map[string]Summary {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := map[string]Summary{}
	for k, v := range h.vals {
		b := append([]float64(nil), v.buf...)
		sort.Float64s(b)
		q := func(p float64) float64 {
			if len(b) == 0 {
				return 0
			}
			return b[int(p*float64(len(b)-1))]
		}
		out[k] = Summary{Count: v.n, Mean: v.sum / float64(max(v.n, 1)), P50: q(0.5), P95: q(0.95), P99: q(0.99)}
	}
	return out
}

// Gauge is an up/down value.
type Gauge struct {
	inst metric.Int64UpDownCounter
	mu   sync.Mutex
	vals map[string]*atomic.Int64
}

func NewGauge(name, desc string) *Gauge {
	regMu.Lock()
	defer regMu.Unlock()
	if g, ok := gauges[name]; ok {
		return g
	}
	inst, _ := meter.Int64UpDownCounter(name, metric.WithDescription(desc))
	g := &Gauge{inst: inst, vals: map[string]*atomic.Int64{}}
	gauges[name] = g
	return g
}

func (g *Gauge) Add(ctx context.Context, label string, n int64) {
	g.mu.Lock()
	v, ok := g.vals[label]
	if !ok {
		v = new(atomic.Int64)
		g.vals[label] = v
	}
	g.mu.Unlock()
	v.Add(n)
	g.inst.Add(ctx, n, metric.WithAttributes(attribute.String("kind", label)))
}

func (g *Gauge) Get(label string) int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	if v, ok := g.vals[label]; ok {
		return v.Load()
	}
	return 0
}

// Snapshot returns every in-process counter and gauge value, keyed as
// "metric{label}". Used by `afs stats` and the benchmark harness.
func Snapshot() map[string]int64 {
	regMu.Lock()
	defer regMu.Unlock()
	out := map[string]int64{}
	for name, c := range counters {
		c.mu.Lock()
		for l, v := range c.vals {
			out[name+"{"+l+"}"] = v.Load()
		}
		c.mu.Unlock()
	}
	for name, g := range gauges {
		g.mu.Lock()
		for l, v := range g.vals {
			out[name+"{"+l+"}"] = v.Load()
		}
		g.mu.Unlock()
	}
	return out
}

// LatencySnapshot returns every histogram's per-label summary.
func LatencySnapshot() map[string]map[string]Summary {
	regMu.Lock()
	hs := make(map[string]*Histogram, len(hists))
	for k, v := range hists {
		hs[k] = v
	}
	regMu.Unlock()
	out := map[string]map[string]Summary{}
	for k, h := range hs {
		out[k] = h.Summaries()
	}
	return out
}

// Span starts a tracing span.
func Span(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return Tracer.Start(ctx, name, trace.WithAttributes(attrs...))
}

// Well-known instruments shared across packages.
var (
	ObjRequests   = NewCounter("agentfs_object_requests", "Object storage requests by operation")
	ObjBytesIn    = NewCounter("agentfs_object_bytes_read", "Bytes read from object storage")
	ObjBytesOut   = NewCounter("agentfs_object_bytes_written", "Bytes written to object storage")
	ObjErrors     = NewCounter("agentfs_object_errors", "Failed object storage requests by operation")
	ObjLatency    = NewHistogram("agentfs_object_latency", "Object storage request latency")
	CacheHits     = NewCounter("agentfs_cache_hits", "Cache hits by cache layer")
	CacheMisses   = NewCounter("agentfs_cache_misses", "Cache misses by cache layer")
	CacheBytes    = NewGauge("agentfs_cache_bytes", "Cache occupancy in bytes by layer")
	FSOpLatency   = NewHistogram("agentfs_fs_op_latency", "Filesystem operation latency by operation")
	FSOpErrors    = NewCounter("agentfs_fs_op_errors", "Failed filesystem operations by operation")
	MetaLatency   = NewHistogram("agentfs_meta_latency", "Metadata database latency by query")
	MetaTx        = NewCounter("agentfs_meta_transactions", "Metadata database transactions by kind")
	VersionLat    = NewHistogram("agentfs_version_latency", "Snapshot/branch/commit/mount latency")
	DataBytes     = NewCounter("agentfs_data_bytes", "Logical vs physical data bytes (logical_written, physical_written, dedup_saved, logical_read, physical_read)")
	GCStats       = NewCounter("agentfs_gc", "Garbage collection activity")
	ActiveLeases  = NewGauge("agentfs_active", "Active leases and mounts")
	RPCLatency    = NewHistogram("agentfs_rpc_latency", "RPC latency by procedure")
)
