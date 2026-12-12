// Package s3 implements storage.Store on any S3-compatible service.
package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"agentfs/internal/storage"
)

type Config struct {
	Endpoint  string // host:port
	AccessKey string
	SecretKey string
	Bucket    string
	Region    string
	Secure    bool
	// Prefix is prepended to every key (e.g. a deployment namespace).
	Prefix string
}

type Store struct {
	c      *minio.Client
	bucket string
	prefix string
}

func New(ctx context.Context, cfg Config) (*Store, error) {
	tr := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
	c, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:     credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure:    cfg.Secure,
		Region:    cfg.Region,
		Transport: tr,
	})
	if err != nil {
		return nil, err
	}
	s := &Store{c: c, bucket: cfg.Bucket, prefix: cfg.Prefix}
	ok, err := c.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("s3 bucket check: %w", err)
	}
	if !ok {
		if err := c.MakeBucket(ctx, cfg.Bucket, minio.MakeBucketOptions{Region: cfg.Region}); err != nil {
			if ok2, _ := c.BucketExists(ctx, cfg.Bucket); !ok2 {
				return nil, fmt.Errorf("s3 make bucket: %w", err)
			}
		}
	}
	return s, nil
}

func (s *Store) Name() string { return "s3" }

func (s *Store) k(key string) string { return s.prefix + key }

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	var er minio.ErrorResponse
	if errors.As(err, &er) && (er.Code == minio.NoSuchKey || er.StatusCode == http.StatusNotFound) {
		return storage.ErrNotFound
	}
	return err
}

func (s *Store) Put(ctx context.Context, key string, data []byte) error {
	return s.PutStream(ctx, key, bytes.NewReader(data), int64(len(data)))
}

func (s *Store) PutStream(ctx context.Context, key string, r io.Reader, size int64) error {
	_, err := s.c.PutObject(ctx, s.bucket, s.k(key), r, size, minio.PutObjectOptions{
		ContentType:      "application/octet-stream",
		DisableMultipart: size >= 0 && size < 64<<20,
	})
	return mapErr(err)
}

func (s *Store) Get(ctx context.Context, key string) ([]byte, error) {
	o, err := s.c.GetObject(ctx, s.bucket, s.k(key), minio.GetObjectOptions{})
	if err != nil {
		return nil, mapErr(err)
	}
	defer o.Close()
	b, err := io.ReadAll(o)
	return b, mapErr(err)
}

func (s *Store) GetRange(ctx context.Context, key string, off, length int64) ([]byte, error) {
	if length <= 0 {
		return nil, nil
	}
	opts := minio.GetObjectOptions{}
	if err := opts.SetRange(off, off+length-1); err != nil {
		return nil, err
	}
	o, err := s.c.GetObject(ctx, s.bucket, s.k(key), opts)
	if err != nil {
		return nil, mapErr(err)
	}
	defer o.Close()
	// The object may end before off+length; S3 then returns a short body.
	buf, err := io.ReadAll(io.LimitReader(o, length))
	if err != nil {
		return nil, mapErr(err)
	}
	if len(buf) == 0 {
		return nil, fmt.Errorf("range read %s at %d: empty", key, off)
	}
	return buf, nil
}

func (s *Store) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	o, err := s.c.GetObject(ctx, s.bucket, s.k(key), minio.GetObjectOptions{})
	if err != nil {
		return nil, mapErr(err)
	}
	if _, err := o.Stat(); err != nil {
		o.Close()
		return nil, mapErr(err)
	}
	return o, nil
}

func (s *Store) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	st, err := s.c.StatObject(ctx, s.bucket, s.k(key), minio.StatObjectOptions{})
	if err != nil {
		return storage.ObjectInfo{}, mapErr(err)
	}
	return storage.ObjectInfo{Key: key, Size: st.Size, Modified: st.LastModified}, nil
}

func (s *Store) Delete(ctx context.Context, key string) error {
	return mapErr(s.c.RemoveObject(ctx, s.bucket, s.k(key), minio.RemoveObjectOptions{}))
}

func (s *Store) List(ctx context.Context, prefix string, fn func(storage.ObjectInfo) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := s.c.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: s.k(prefix), Recursive: true})
	var ferr error
	for o := range ch {
		if ferr != nil {
			continue // drain
		}
		if o.Err != nil {
			ferr = o.Err
			cancel()
			continue
		}
		key := o.Key[len(s.prefix):]
		if err := fn(storage.ObjectInfo{Key: key, Size: o.Size, Modified: o.LastModified}); err != nil {
			ferr = err
			cancel()
		}
	}
	return ferr
}
