package client

import (
	"context"

	"connectrpc.com/connect"

	"agentfs/internal/core"
	"agentfs/internal/objects"
	pb "agentfs/pkg/protocol/agentfs/v1"
	"agentfs/pkg/protocol/agentfs/v1/agentfsv1connect"
)

// RemoteObjects implements objects.API over the session service, so a
// client engine reads and writes immutable objects without object store
// credentials. The server verifies every uploaded object's address.
type RemoteObjects struct {
	S agentfsv1connect.SessionServiceClient
}

var _ objects.API = (*RemoteObjects)(nil)

func (r *RemoteObjects) Lookup(ctx context.Context, hs []core.Hash) (map[core.Hash]objects.Location, error) {
	req := &pb.LookupObjectsRequest{Hashes: make([][]byte, len(hs))}
	for i := range hs {
		req.Hashes[i] = hs[i].Bytes()
	}
	resp, err := r.S.LookupObjects(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	out := make(map[core.Hash]objects.Location, len(resp.Msg.Found))
	for _, l := range resp.Msg.Found {
		h, err := core.HashFromBytes(l.Hash)
		if err != nil {
			return nil, err
		}
		p, err := core.HashFromBytes(l.Pack)
		if err != nil {
			return nil, err
		}
		out[h] = objects.Location{Kind: objects.Kind(l.Kind), Ref: core.Ref{Hash: h, Size: l.Size, Stored: l.Stored, Pack: p, Off: l.Off}}
	}
	return out, nil
}

func (r *RemoteObjects) Put(ctx context.Context, objs []objects.Object) error {
	req := &pb.PutObjectsRequest{Objects: make([]*pb.PutObject, len(objs))}
	for i, o := range objs {
		req.Objects[i] = &pb.PutObject{Hash: o.Hash.Bytes(), Kind: uint32(o.Kind), Size: o.Size, Data: o.Data}
	}
	_, err := r.S.PutObjects(ctx, connect.NewRequest(req))
	return err
}

func (r *RemoteObjects) PutPack(ctx context.Context, id core.Hash, data []byte) error {
	_, err := r.S.PutPack(ctx, connect.NewRequest(&pb.PutPackRequest{Id: id.Bytes(), Data: data}))
	return err
}

func (r *RemoteObjects) Get(ctx context.Context, h core.Hash) ([]byte, error) {
	resp, err := r.S.GetObject(ctx, connect.NewRequest(&pb.GetObjectRequest{Hash: h.Bytes()}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.Data, nil
}

func (r *RemoteObjects) GetPackRange(ctx context.Context, pack core.Hash, off, n int64) ([]byte, error) {
	resp, err := r.S.GetPackRange(ctx, connect.NewRequest(&pb.GetPackRangeRequest{Pack: pack.Bytes(), Offset: off, Length: n}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.Data, nil
}
