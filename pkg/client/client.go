// Package client is the agentfs Go SDK.
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"golang.org/x/net/http2"

	"agentfs/internal/meta"
	"agentfs/internal/server"
	pb "agentfs/pkg/protocol/agentfs/v1"
	"agentfs/pkg/protocol/agentfs/v1/agentfsv1connect"
)

// Client talks to an agentfs server.
type Client struct {
	FS       agentfsv1connect.FilesystemServiceClient
	Files    agentfsv1connect.FileServiceClient
	Sessions agentfsv1connect.SessionServiceClient
	endpoint string
}

// New creates a client. endpoint is e.g. "http://localhost:7070".
func New(endpoint, token string) *Client {
	// HTTP/2 cleartext gives multiplexed concurrent RPCs over few
	// connections (important for parallel object fetches).
	hc := &http.Client{Transport: &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
		ReadIdleTimeout: 30 * time.Second,
	}}
	if strings.HasPrefix(endpoint, "https://") {
		hc = &http.Client{Transport: &http.Transport{ForceAttemptHTTP2: true, MaxIdleConnsPerHost: 64}}
	}
	opts := []connect.ClientOption{
		connect.WithInterceptors(authHeader(token)),
		connect.WithReadMaxBytes(128 << 20),
		connect.WithSendMaxBytes(128 << 20),
	}
	return &Client{
		FS:       agentfsv1connect.NewFilesystemServiceClient(hc, endpoint, opts...),
		Files:    agentfsv1connect.NewFileServiceClient(hc, endpoint, opts...),
		Sessions: agentfsv1connect.NewSessionServiceClient(hc, endpoint, opts...),
		endpoint: endpoint,
	}
}

type tokenInterceptor struct{ token string }

func authHeader(token string) connect.Interceptor { return &tokenInterceptor{token} }

func (t *tokenInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		req.Header().Set("Authorization", "Bearer "+t.token)
		resp, err := next(ctx, req)
		return resp, Convert(err)
	}
}

func (t *tokenInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		conn.RequestHeader().Set("Authorization", "Bearer "+t.token)
		return conn
	}
}

func (t *tokenInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

// Typed errors (errors.Is works against these).
var (
	ErrConflict    = meta.ErrConflict
	ErrLeaseHeld   = meta.ErrLeaseHeld
	ErrStaleWriter = meta.ErrStaleWriter
	ErrNotFound    = meta.ErrNotFound
	ErrExists      = meta.ErrExists
	ErrForbidden   = meta.ErrForbidden
	ErrQuota       = meta.ErrQuota
)

// Error wraps a server error with its sentinel and errno.
type Error struct {
	Err      *connect.Error
	Sentinel error
	Errno    syscall.Errno
}

func (e *Error) Error() string { return e.Err.Message() }
func (e *Error) Unwrap() []error {
	out := []error{e.Err}
	if e.Sentinel != nil {
		out = append(out, e.Sentinel)
	}
	if e.Errno != 0 {
		out = append(out, e.Errno)
	}
	return out
}

var sentinels = map[string]error{"conflict": meta.ErrConflict, "lease_held": meta.ErrLeaseHeld, "stale_writer": meta.ErrStaleWriter,
	"not_found": meta.ErrNotFound, "exists": meta.ErrExists, "forbidden": meta.ErrForbidden, "quota": meta.ErrQuota,
	"commit_slow": meta.ErrCommitSlow}

// Convert maps a Connect error to *Error so callers can use errors.Is with
// SDK sentinels and syscall errnos.
func Convert(err error) error {
	var ce *connect.Error
	if err == nil || !errors.As(err, &ce) {
		return err
	}
	var already *Error
	if errors.As(err, &already) {
		return err
	}
	out := &Error{Err: ce}
	if s, ok := sentinels[ce.Meta().Get("x-agentfs-error")]; ok {
		out.Sentinel = s
	}
	if n := ce.Meta().Get(server.ErrnoKey); n != "" {
		out.Errno = server.ErrnoByName[n]
	}
	if out.Errno == 0 && ce.Code() == connect.CodeNotFound {
		out.Errno = syscall.ENOENT
	}
	return out
}

// Errno extracts a POSIX errno from an error (EIO if none).
func Errno(err error) syscall.Errno {
	var e syscall.Errno
	if errors.As(err, &e) {
		return e
	}
	var ce *Error
	if errors.As(err, &ce) {
		switch {
		case ce.Sentinel == meta.ErrStaleWriter || ce.Sentinel == meta.ErrForbidden:
			return syscall.EACCES
		case ce.Sentinel == meta.ErrQuota:
			return syscall.EDQUOT
		}
	}
	return syscall.EIO
}

// ResolveRef resolves a filesystem ref.
func (c *Client) ResolveRef(ctx context.Context, fs, ref string) (*pb.ResolveRefResponse, error) {
	r, err := c.FS.ResolveRef(ctx, connect.NewRequest(&pb.ResolveRefRequest{Filesystem: fs, Ref: ref}))
	if err != nil {
		return nil, err
	}
	return r.Msg, nil
}

// ReadFile reads a whole file (or a range) through the gateway.
func (c *Client) ReadFile(ctx context.Context, fs, ref, path string, off, length int64) ([]byte, *pb.FileInfo, error) {
	st, err := c.Files.ReadFile(ctx, connect.NewRequest(&pb.ReadFileRequest{Filesystem: fs, Ref: ref, Path: path, Offset: off, Length: length}))
	if err != nil {
		return nil, nil, err
	}
	defer st.Close()
	var out []byte
	var info *pb.FileInfo
	for st.Receive() {
		if st.Msg().Info != nil {
			info = st.Msg().Info
			if length <= 0 {
				out = make([]byte, 0, info.Size)
			}
		}
		out = append(out, st.Msg().Data...)
	}
	return out, info, Convert(st.Err())
}

// WriteFile writes a file through the gateway (committed on return).
func (c *Client) WriteFile(ctx context.Context, req *pb.WriteFileRequest) (*pb.MutationResult, error) {
	r, err := c.Files.WriteFile(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return r.Msg, nil
}
