// Package nbd serves a file in an agentfs volume as a Network Block Device
// (experiment C: block-level architecture, comparable to OverlayBD). The
// kernel's NBD client turns it into /dev/nbdN, on which any local
// filesystem (ext4) runs with full kernel-native semantics; agentfs
// provides lazy fetching, copy-on-write snapshots and branching of the
// disk image underneath.
//
// Implements the fixed-newstyle handshake (NBD_OPT_EXPORT_NAME, NBD_OPT_GO,
// NBD_OPT_INFO) and simple replies for READ, WRITE, FLUSH, TRIM,
// WRITE_ZEROES and DISC.
package nbd

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"syscall"

	"agentfs/internal/core"
	"agentfs/internal/engine"
)

const (
	nbdMagic        = 0x4e42444d41474943
	ihaveopt        = 0x49484156454F5054
	optReplyMagic   = 0x3e889045565a9
	requestMagic    = 0x25609513
	simpleReplyMag  = 0x67446698
	flagFixedNew    = 1 << 0
	flagNoZeroes    = 1 << 1
	optExportName   = 1
	optAbort        = 2
	optInfo         = 6
	optGo           = 7
	repAck          = 1
	repInfo         = 3
	repErrUnsup     = 1<<31 | 1
	infoExport      = 0
	tflagHasFlags   = 1 << 0
	tflagSendFlush  = 1 << 2
	tflagSendFUA    = 1 << 3
	tflagSendTrim   = 1 << 5
	tflagWriteZeros = 1 << 6
	cmdRead         = 0
	cmdWrite        = 1
	cmdDisc         = 2
	cmdFlush        = 3
	cmdTrim         = 4
	cmdWriteZeroes  = 6
	cmdFlagFUA      = 1 << 0
	maxRequest      = 32 << 20
)

// Server exports one file of a volume.
type Server struct {
	Vol  *engine.Volume
	Ino  core.Ino
	Size uint64
	// Flush is called for FLUSH and FUA writes (durable mode publishes a
	// commit). nil: flush only orders writes (checkpointed mode).
	Flush func(ctx context.Context) error
}

// Serve handles connections until ln is closed.
func (s *Server) Serve(ln net.Listener) error {
	for {
		c, err := ln.Accept()
		if err != nil {
			return err
		}
		go func() {
			if err := s.handle(c); err != nil && !errors.Is(err, io.EOF) {
				slog.Warn("nbd connection ended", "err", err)
			}
			c.Close()
		}()
	}
}

func (s *Server) handle(c net.Conn) error {
	be := binary.BigEndian
	var hdr [18]byte
	be.PutUint64(hdr[0:], nbdMagic)
	be.PutUint64(hdr[8:], ihaveopt)
	be.PutUint16(hdr[16:], flagFixedNew|flagNoZeroes)
	if _, err := c.Write(hdr[:]); err != nil {
		return err
	}
	var cf [4]byte
	if _, err := io.ReadFull(c, cf[:]); err != nil {
		return err
	}
	noZeroes := be.Uint32(cf[:])&flagNoZeroes != 0
	tflags := uint16(tflagHasFlags | tflagSendFlush | tflagSendFUA | tflagSendTrim | tflagWriteZeros)
	reply := func(opt, typ uint32, data []byte) error {
		b := make([]byte, 20+len(data))
		be.PutUint64(b[0:], optReplyMagic)
		be.PutUint32(b[8:], opt)
		be.PutUint32(b[12:], typ)
		be.PutUint32(b[16:], uint32(len(data)))
		copy(b[20:], data)
		_, err := c.Write(b)
		return err
	}
	// Option haggling.
	for {
		var oh [16]byte
		if _, err := io.ReadFull(c, oh[:]); err != nil {
			return err
		}
		if be.Uint64(oh[0:]) != ihaveopt {
			return errors.New("nbd: bad option magic")
		}
		opt, n := be.Uint32(oh[8:]), be.Uint32(oh[12:])
		if n > 4096 {
			return errors.New("nbd: option too large")
		}
		data := make([]byte, n)
		if _, err := io.ReadFull(c, data); err != nil {
			return err
		}
		switch opt {
		case optExportName:
			b := make([]byte, 10, 134)
			be.PutUint64(b[0:], s.Size)
			be.PutUint16(b[8:], tflags)
			if !noZeroes {
				b = append(b, make([]byte, 124)...)
			}
			if _, err := c.Write(b); err != nil {
				return err
			}
			return s.transmit(c)
		case optInfo, optGo:
			info := make([]byte, 12)
			be.PutUint16(info[0:], infoExport)
			be.PutUint64(info[2:], s.Size)
			be.PutUint16(info[10:], tflags)
			if err := reply(opt, repInfo, info); err != nil {
				return err
			}
			if err := reply(opt, repAck, nil); err != nil {
				return err
			}
			if opt == optGo {
				return s.transmit(c)
			}
		case optAbort:
			reply(opt, repAck, nil)
			return io.EOF
		default:
			if err := reply(opt, repErrUnsup, nil); err != nil {
				return err
			}
		}
	}
}

type request struct {
	flags, typ uint16
	handle     uint64
	off        uint64
	length     uint32
	data       []byte
}

func (s *Server) transmit(c net.Conn) error {
	be := binary.BigEndian
	ctx := context.Background()
	var wmu sync.Mutex
	send := func(handle uint64, errno uint32, data []byte) {
		b := make([]byte, 16, 16+len(data))
		be.PutUint32(b[0:], simpleReplyMag)
		be.PutUint32(b[4:], errno)
		be.PutUint64(b[8:], handle)
		wmu.Lock()
		c.Write(append(b, data...))
		wmu.Unlock()
	}
	errnoOf := func(err error) uint32 {
		var e syscall.Errno
		if errors.As(err, &e) {
			return uint32(e)
		}
		return uint32(syscall.EIO)
	}
	// Requests run concurrently (the kernel keeps many in flight; reads
	// that miss the cache wait on object fetches). A flush waits for all
	// earlier requests, as the protocol requires.
	var inflight sync.WaitGroup
	sem := make(chan struct{}, 64)
	for {
		var h [28]byte
		if _, err := io.ReadFull(c, h[:]); err != nil {
			inflight.Wait()
			return err
		}
		if be.Uint32(h[0:]) != requestMagic {
			return errors.New("nbd: bad request magic")
		}
		r := request{flags: be.Uint16(h[4:]), typ: be.Uint16(h[6:]), handle: be.Uint64(h[8:]), off: be.Uint64(h[16:]), length: be.Uint32(h[24:])}
		if r.length > maxRequest {
			return fmt.Errorf("nbd: request of %d bytes too large", r.length)
		}
		if r.typ == cmdWrite {
			r.data = make([]byte, r.length)
			if _, err := io.ReadFull(c, r.data); err != nil {
				return err
			}
		}
		if r.typ == cmdDisc {
			inflight.Wait()
			return io.EOF
		}
		if r.typ == cmdFlush {
			inflight.Wait()
			var err error
			if s.Flush != nil {
				err = s.Flush(ctx)
			}
			if err != nil {
				send(r.handle, errnoOf(err), nil)
			} else {
				send(r.handle, 0, nil)
			}
			continue
		}
		if r.off+uint64(r.length) > s.Size {
			send(r.handle, uint32(syscall.EINVAL), nil)
			continue
		}
		sem <- struct{}{}
		inflight.Add(1)
		go func(r request) {
			defer func() { <-sem; inflight.Done() }()
			switch r.typ {
			case cmdRead:
				buf := make([]byte, r.length)
				n := 0
				for n < len(buf) {
					k, err := s.Vol.Read(ctx, s.Ino, buf[n:], int64(r.off)+int64(n), nil)
					if err != nil {
						send(r.handle, errnoOf(err), nil)
						return
					}
					if k == 0 {
						break // past EOF of a short image reads as zeros
					}
					n += k
				}
				send(r.handle, 0, buf)
			case cmdWrite, cmdWriteZeroes:
				data := r.data
				if r.typ == cmdWriteZeroes {
					data = make([]byte, r.length)
				}
				if _, err := s.Vol.Write(ctx, s.Ino, data, int64(r.off)); err != nil {
					send(r.handle, errnoOf(err), nil)
					return
				}
				if r.flags&cmdFlagFUA != 0 && s.Flush != nil {
					if err := s.Flush(ctx); err != nil {
						send(r.handle, errnoOf(err), nil)
						return
					}
				}
				send(r.handle, 0, nil)
			case cmdTrim:
				// Advisory; space is reclaimed when blocks are rewritten.
				send(r.handle, 0, nil)
			default:
				send(r.handle, uint32(syscall.EINVAL), nil)
			}
		}(r)
	}
}
