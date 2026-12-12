// Package integration runs end-to-end tests against real PostgreSQL and
// S3-compatible storage (docker compose in deploy/). Tests are skipped if
// the services are unreachable.
package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"

	"agentfs/internal/meta"
	"agentfs/internal/server"
	"agentfs/internal/service"
	"agentfs/internal/storage"
	"agentfs/internal/storage/s3"
	"agentfs/migrations"
	"agentfs/pkg/client"
)

type env struct {
	t      *testing.T
	svc    *service.Service
	meta   *meta.Store
	store  *storage.Faulty
	srv    *httptest.Server
	tenant string
	token  string
	c      *client.Client
}

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func newEnv(t *testing.T, tune ...func(*service.Config)) *env {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	m, err := meta.Open(ctx, getenv("AGENTFS_DATABASE_URL", "postgres://agentfs:agentfs@localhost:55432/agentfs?sslmode=disable"), migrations.FS)
	if err != nil {
		t.Skipf("postgres unavailable: %v", err)
	}
	st, err := s3.New(ctx, s3.Config{Endpoint: getenv("AGENTFS_S3_ENDPOINT", "localhost:58333"), AccessKey: "agentfs", SecretKey: "agentfs-secret", Bucket: "agentfs-test"})
	if err != nil {
		m.Close()
		t.Skipf("s3 unavailable: %v", err)
	}
	f := storage.NewFaulty(st)
	cfg := service.DefaultConfig()
	cfg.CacheDir = t.TempDir()
	cfg.GCGrace = 3 * time.Second
	cfg.MaxCommitAge = 2 * time.Second
	cfg.LeaseTTL = 3 * time.Second
	cfg.MountTTL = 5 * time.Second
	cfg.GatewayIdle = 2 * time.Second
	for _, fn := range tune {
		fn(&cfg)
	}
	svc, err := service.New(cfg, m, storage.NewMetered(f))
	if err != nil {
		t.Fatal(err)
	}
	tenant := "t" + randHex(6)
	token := "tok-" + randHex(16)
	if err := m.EnsureTenant(ctx, tenant, tenant); err != nil {
		t.Fatal(err)
	}
	if err := m.CreateToken(ctx, token, meta.Token{TenantID: tenant, Name: "test-admin", Access: meta.AccessAdmin}, nil); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(h2c.NewHandler(server.Handler(svc, nil), &http2.Server{}))
	srv.Config.Handler = h2c.NewHandler(server.Handler(svc, nil), &http2.Server{})
	srv.Start()
	e := &env{t: t, svc: svc, meta: m, store: f, srv: srv, tenant: tenant, token: token, c: client.New(srv.URL, token)}
	t.Cleanup(func() {
		srv.Close()
		svc.Close()
		m.Close()
	})
	return e
}

// tokenFor creates an additional token.
func (e *env) tokenFor(access string, fsID *string) *client.Client {
	tok := "tok-" + randHex(16)
	if err := e.meta.CreateToken(context.Background(), tok, meta.Token{TenantID: e.tenant, Name: "scoped", Access: access, FsID: fsID}, nil); err != nil {
		e.t.Fatal(err)
	}
	return client.New(e.srv.URL, tok)
}

var _ = http.StatusOK
