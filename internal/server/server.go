// Package server exposes the service over ConnectRPC (HTTP/1.1 + HTTP/2,
// Connect, gRPC and gRPC-Web protocols).
package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"time"

	"connectrpc.com/connect"

	"agentfs/internal/meta"
	"agentfs/internal/obs"
	"agentfs/internal/service"
	"agentfs/pkg/protocol/agentfs/v1/agentfsv1connect"
)

type ctxKey struct{}

// PrincipalFrom returns the authenticated caller.
func PrincipalFrom(ctx context.Context) service.Principal {
	p, _ := ctx.Value(ctxKey{}).(service.Principal)
	return p
}

type authCache struct {
	mu sync.Mutex
	m  map[string]authEntry
}

type authEntry struct {
	p   service.Principal
	exp time.Time
}

// AuthInterceptor resolves bearer tokens to principals.
func AuthInterceptor(m *meta.Store) connect.Interceptor {
	c := &authCache{m: map[string]authEntry{}}
	resolve := func(ctx context.Context, h http.Header) (context.Context, error) {
		tok := strings.TrimPrefix(h.Get("Authorization"), "Bearer ")
		if tok == "" {
			return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("missing bearer token"))
		}
		c.mu.Lock()
		e, ok := c.m[tok]
		c.mu.Unlock()
		if !ok || time.Now().After(e.exp) {
			t, err := m.LookupToken(ctx, tok)
			if err != nil {
				return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("invalid token"))
			}
			e = authEntry{p: service.Principal{Tenant: t.TenantID, Actor: t.Name, Access: t.Access, FsID: t.FsID}, exp: time.Now().Add(30 * time.Second)}
			c.mu.Lock()
			c.m[tok] = e
			c.mu.Unlock()
		}
		return context.WithValue(ctx, ctxKey{}, e.p), nil
	}
	return &interceptor{resolve: resolve}
}

type interceptor struct {
	resolve func(context.Context, http.Header) (context.Context, error)
}

func (i *interceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		start := time.Now()
		ctx, err := i.resolve(ctx, req.Header())
		if err != nil {
			return nil, err
		}
		ctx, span := obs.Span(ctx, req.Spec().Procedure)
		defer span.End()
		resp, err := next(ctx, req)
		proc := req.Spec().Procedure[strings.LastIndex(req.Spec().Procedure, "/")+1:]
		obs.RPCLatency.Since(ctx, proc, start)
		if err != nil {
			obs.FSOpErrors.Add(ctx, "rpc_"+proc, 1)
		}
		return resp, toConnect(err)
	}
}

func (i *interceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (i *interceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		ctx, err := i.resolve(ctx, conn.RequestHeader())
		if err != nil {
			return err
		}
		return toConnect(next(ctx, conn))
	}
}

// ErrnoKey is the error metadata key carrying a POSIX errno name.
const ErrnoKey = "x-agentfs-errno"

var errnoNames = map[syscall.Errno]string{
	syscall.ENOENT: "ENOENT", syscall.EEXIST: "EEXIST", syscall.ENOTDIR: "ENOTDIR", syscall.EISDIR: "EISDIR",
	syscall.ENOTEMPTY: "ENOTEMPTY", syscall.EINVAL: "EINVAL", syscall.EROFS: "EROFS", syscall.EPERM: "EPERM",
	syscall.EACCES: "EACCES", syscall.ELOOP: "ELOOP", syscall.ENAMETOOLONG: "ENAMETOOLONG", syscall.EFBIG: "EFBIG",
	syscall.ENODATA: "ENODATA", syscall.ESTALE: "ESTALE", syscall.EAGAIN: "EAGAIN", syscall.ENOSPC: "ENOSPC",
	syscall.EXDEV: "EXDEV", syscall.ERANGE: "ERANGE", syscall.E2BIG: "E2BIG", syscall.ENXIO: "ENXIO",
}

// ErrnoByName maps names back to errnos (used by clients).
var ErrnoByName = func() map[string]syscall.Errno {
	m := map[string]syscall.Errno{}
	for k, v := range errnoNames {
		m[v] = k
	}
	return m
}()

func toConnect(err error) error {
	if err == nil {
		return nil
	}
	var ce *connect.Error
	if errors.As(err, &ce) {
		return err
	}
	code := connect.CodeInternal
	var errno syscall.Errno
	switch {
	case errors.Is(err, meta.ErrNotFound):
		code = connect.CodeNotFound
	case errors.Is(err, meta.ErrExists):
		code = connect.CodeAlreadyExists
	case errors.Is(err, meta.ErrConflict), errors.Is(err, meta.ErrCommitSlow):
		code = connect.CodeAborted
	case errors.Is(err, meta.ErrLeaseHeld):
		code = connect.CodeFailedPrecondition
	case errors.Is(err, meta.ErrStaleWriter):
		code = connect.CodePermissionDenied
	case errors.Is(err, meta.ErrForbidden):
		code = connect.CodePermissionDenied
	case errors.Is(err, meta.ErrQuota):
		code = connect.CodeResourceExhausted
	case errors.Is(err, context.Canceled):
		code = connect.CodeCanceled
	case errors.Is(err, context.DeadlineExceeded):
		code = connect.CodeDeadlineExceeded
	case errors.As(err, &errno):
		switch errno {
		case syscall.ENOENT:
			code = connect.CodeNotFound
		case syscall.EEXIST:
			code = connect.CodeAlreadyExists
		case syscall.EROFS, syscall.EPERM, syscall.EACCES:
			code = connect.CodePermissionDenied
		default:
			code = connect.CodeInvalidArgument
		}
	}
	out := connect.NewError(code, err)
	if errno != 0 {
		if n, ok := errnoNames[errno]; ok {
			out.Meta().Set(ErrnoKey, n)
		}
	}
	// Name the sentinel so clients can reconstruct typed errors.
	for name, sentinel := range map[string]error{"conflict": meta.ErrConflict, "lease_held": meta.ErrLeaseHeld,
		"stale_writer": meta.ErrStaleWriter, "not_found": meta.ErrNotFound, "exists": meta.ErrExists,
		"forbidden": meta.ErrForbidden, "quota": meta.ErrQuota, "commit_slow": meta.ErrCommitSlow} {
		if errors.Is(err, sentinel) {
			out.Meta().Set("x-agentfs-error", name)
		}
	}
	return out
}

// Handler builds the HTTP handler serving every service.
func Handler(svc *service.Service, metrics http.Handler) http.Handler {
	opts := []connect.HandlerOption{
		connect.WithInterceptors(AuthInterceptor(svc.Meta)),
		connect.WithReadMaxBytes(128 << 20),
		connect.WithSendMaxBytes(128 << 20),
	}
	mux := http.NewServeMux()
	path, h := agentfsv1connect.NewFilesystemServiceHandler(&fsHandler{svc: svc}, opts...)
	mux.Handle(path, h)
	path, h = agentfsv1connect.NewFileServiceHandler(&fileHandler{svc: svc}, opts...)
	mux.Handle(path, h)
	path, h = agentfsv1connect.NewSessionServiceHandler(&sessionHandler{svc: svc}, opts...)
	mux.Handle(path, h)
	if metrics != nil {
		mux.Handle("/metrics", metrics)
	}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := svc.Meta.Ping(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/debug/stats", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"counters": obs.Snapshot(), "latency": obs.LatencySnapshot()})
	})
	return mux
}
