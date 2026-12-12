// Command afs-server runs the agentfs metadata/gateway server.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"

	"agentfs/internal/meta"
	"agentfs/internal/obs"
	"agentfs/internal/server"
	"agentfs/internal/service"
	"agentfs/internal/storage"
	"agentfs/internal/storage/local"
	"agentfs/internal/storage/s3"
	"agentfs/migrations"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envDur(k string, def time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func main() {
	// Admin subcommand, run where the server's DB credentials live (e.g.
	// docker compose exec afs-server afs-server tenant-create NAME TOKEN).
	// Benchmarks use it to give every run a fresh tenant, so per-tenant
	// dedup can't reuse objects uploaded by an earlier run.
	if len(os.Args) == 4 && os.Args[1] == "tenant-create" {
		ctx := context.Background()
		m, err := meta.Open(ctx, env("AGENTFS_DATABASE_URL", "postgres://agentfs:agentfs@localhost:55432/agentfs?sslmode=disable"), migrations.FS)
		if err != nil {
			fatal("metadata store", err)
		}
		defer m.Close()
		name, token := os.Args[2], os.Args[3]
		if err := m.EnsureTenant(ctx, name, name); err != nil {
			fatal("create tenant", err)
		}
		if err := m.CreateToken(ctx, token, meta.Token{TenantID: name, Name: name + "-admin", Access: meta.AccessAdmin}, nil); err != nil {
			fatal("create token", err)
		}
		fmt.Printf("tenant %s created with an admin token\n", name)
		return
	}
	listen := flag.String("listen", env("AGENTFS_LISTEN", ":7070"), "listen address")
	dsn := flag.String("db", env("AGENTFS_DATABASE_URL", "postgres://agentfs:agentfs@localhost:55432/agentfs?sslmode=disable"), "PostgreSQL DSN")
	backend := flag.String("storage", env("AGENTFS_STORAGE", "s3"), "object storage backend: s3 | local")
	localDir := flag.String("local-dir", env("AGENTFS_LOCAL_DIR", "./.data/objects"), "local backend directory")
	s3ep := flag.String("s3-endpoint", env("AGENTFS_S3_ENDPOINT", "localhost:58333"), "S3 endpoint host:port")
	s3ak := flag.String("s3-access-key", env("AGENTFS_S3_ACCESS_KEY", "agentfs"), "S3 access key")
	s3sk := flag.String("s3-secret-key", env("AGENTFS_S3_SECRET_KEY", "agentfs-secret"), "S3 secret key")
	s3bucket := flag.String("s3-bucket", env("AGENTFS_S3_BUCKET", "agentfs"), "S3 bucket")
	s3tls := flag.Bool("s3-tls", env("AGENTFS_S3_TLS", "") == "1", "use TLS for S3")
	cacheDir := flag.String("cache-dir", env("AGENTFS_CACHE_DIR", "./.data/server-cache"), "server cache directory")
	latency := flag.Duration("inject-latency", envDur("AGENTFS_INJECT_LATENCY", 0), "add latency to every object request (models remote storage)")
	grace := flag.Duration("gc-grace", envDur("AGENTFS_GC_GRACE", time.Hour), "GC grace period")
	maxCommit := flag.Duration("max-commit-age", envDur("AGENTFS_MAX_COMMIT_AGE", 20*time.Minute), "maximum commit duration (must be < gc-grace)")
	leaseTTL := flag.Duration("lease-ttl", envDur("AGENTFS_LEASE_TTL", 30*time.Second), "writer lease TTL")
	bootstrapTenant := flag.String("bootstrap-tenant", env("AGENTFS_BOOTSTRAP_TENANT", "dev"), "tenant to create at startup")
	bootstrapToken := flag.String("bootstrap-token", env("AGENTFS_BOOTSTRAP_TOKEN", "dev-admin-token"), "admin token to create at startup (empty: none)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	metrics, shutdown, err := obs.Setup(ctx, "afs-server")
	if err != nil {
		fatal("observability", err)
	}
	defer shutdown(context.Background())

	m, err := meta.Open(ctx, *dsn, migrations.FS)
	if err != nil {
		fatal("metadata store", err)
	}
	defer m.Close()

	var st storage.Store
	switch *backend {
	case "s3":
		st, err = s3.New(ctx, s3.Config{Endpoint: *s3ep, AccessKey: *s3ak, SecretKey: *s3sk, Bucket: *s3bucket, Secure: *s3tls})
	case "local":
		st, err = local.New(*localDir, true)
	default:
		err = errors.New("unknown storage backend " + *backend)
	}
	if err != nil {
		fatal("object storage", err)
	}
	if *latency > 0 {
		f := storage.NewFaulty(st)
		f.SetLatency(*latency)
		st = f
	}
	st = storage.NewMetered(st)

	cfg := service.DefaultConfig()
	cfg.CacheDir = *cacheDir
	cfg.GCGrace = *grace
	cfg.MaxCommitAge = *maxCommit
	cfg.LeaseTTL = *leaseTTL
	if sec := os.Getenv("AGENTFS_SECRET"); sec != "" {
		cfg.Secret = []byte(sec)
	}
	svc, err := service.New(cfg, m, st)
	if err != nil {
		fatal("service", err)
	}
	defer svc.Close()

	if *bootstrapTenant != "" {
		if err := m.EnsureTenant(ctx, *bootstrapTenant, *bootstrapTenant); err != nil {
			fatal("bootstrap tenant", err)
		}
		if *bootstrapToken != "" {
			if err := m.CreateToken(ctx, *bootstrapToken, meta.Token{TenantID: *bootstrapTenant, Name: "bootstrap-admin", Access: meta.AccessAdmin}, nil); err != nil {
				fatal("bootstrap token", err)
			}
		}
	}

	h := server.Handler(svc, metrics)
	srv := &http.Server{Addr: *listen, Handler: h2c.NewHandler(h, &http2.Server{MaxConcurrentStreams: 1000}), ReadHeaderTimeout: 10 * time.Second}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		fatal("listen", err)
	}
	slog.Info("afs-server listening", "addr", ln.Addr().String(), "storage", *backend, "pid", strconv.Itoa(os.Getpid()))
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fatal("serve", err)
	}
}

func fatal(what string, err error) {
	slog.Error("fatal", "what", what, "err", err)
	os.Exit(1)
}
