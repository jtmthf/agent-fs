package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"connectrpc.com/connect"

	"agentfs/internal/core"
	"agentfs/internal/engine"
	"agentfs/internal/gc"
	"agentfs/internal/meta"
	"agentfs/internal/objects"
	"agentfs/internal/service"
	pb "agentfs/pkg/protocol/agentfs/v1"
)

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func ms(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func pbFS(f meta.Filesystem) *pb.Filesystem {
	return &pb.Filesystem{Id: f.ID, Name: f.Name, TenantId: f.TenantID, DefaultBranch: f.DefaultBranch, ClonedFrom: deref(f.ClonedFrom),
		CreatedAtUnixMs: ms(f.CreatedAt), Config: &pb.FSConfig{Chunker: f.Config.Chunker, InlineMax: int32(f.Config.InlineMax),
			PackThreshold: int32(f.Config.PackThreshold), Compress: f.Config.Compress, KeepCheckpoints: int32(f.Config.KeepCheckpoints)}}
}

func fsConfig(c *pb.FSConfig) meta.FSConfig {
	if c == nil {
		return meta.FSConfig{}
	}
	return meta.FSConfig{Chunker: c.Chunker, InlineMax: int(c.InlineMax), PackThreshold: int(c.PackThreshold), Compress: c.Compress,
		KeepCheckpoints: int(c.KeepCheckpoints)}
}

func pbSnap(s meta.Snapshot) *pb.Snapshot {
	return &pb.Snapshot{Id: s.ID, FsId: s.FsID, Name: deref(s.Name), Root: s.Root.String(), ParentId: deref(s.ParentID), Kind: s.Kind,
		Branch: s.Branch, Author: s.Author, Message: s.Message, Metadata: s.Metadata, LogicalBytes: s.LogicalBytes, Files: s.Files,
		CreatedAtUnixMs: ms(s.CreatedAt)}
}

func pbBranch(b meta.Branch) *pb.Branch {
	out := &pb.Branch{FsId: b.FsID, Name: b.Name, HeadId: b.HeadID, HeadRoot: b.HeadRoot.String(), Generation: b.Generation,
		CreatedFrom: deref(b.CreatedFrom), UpdatedAtUnixMs: ms(b.UpdatedAt)}
	if b.LeaseActive(time.Now()) {
		out.LeaseHolder = deref(b.LeaseHolder)
		out.LeaseExpiresUnixMs = ms(*b.LeaseExpires)
		out.LeaseMode = deref(b.LeaseMode)
	}
	return out
}

func pbMount(m meta.Mount) *pb.Mount {
	return &pb.Mount{Id: m.ID, ClientId: m.ClientID, FsId: m.FsID, Branch: deref(m.Branch), SnapshotId: deref(m.SnapshotID),
		Root: m.Root.String(), Mode: m.Mode, ReadOnly: m.ReadOnly, HeartbeatUnixMs: ms(m.Heartbeat)}
}

func pbInfo(f service.FileInfo) *pb.FileInfo {
	return &pb.FileInfo{Path: f.Path, Name: f.Name, Type: f.Type, Size: f.Size, Mode: f.Mode, Uid: f.Uid, Gid: f.Gid, MtimeNs: f.Mtime,
		Ino: f.Ino, Nlink: f.Nlink, Target: f.Target, Version: f.Version}
}

func pbInfos(fs []service.FileInfo) *pb.ListDirResponse {
	out := &pb.ListDirResponse{Entries: make([]*pb.FileInfo, len(fs))}
	for i, f := range fs {
		out.Entries[i] = pbInfo(f)
	}
	return out
}

func pbMut(m service.MutationResult) *pb.MutationResult {
	out := &pb.MutationResult{SnapshotId: m.SnapshotID, Root: m.Root, Generation: m.Generation}
	if m.File != nil {
		out.File = pbInfo(*m.File)
	}
	return out
}

func optStr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// --- FilesystemService ---------------------------------------------------------

type fsHandler struct{ svc *service.Service }

func (h *fsHandler) CreateFilesystem(ctx context.Context, r *connect.Request[pb.CreateFilesystemRequest]) (*connect.Response[pb.CreateFilesystemResponse], error) {
	f, sn, err := h.svc.CreateFilesystem(ctx, PrincipalFrom(ctx), r.Msg.Name, fsConfig(r.Msg.Config))
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.CreateFilesystemResponse{Filesystem: pbFS(f), Initial: pbSnap(sn)}), nil
}

func (h *fsHandler) ListFilesystems(ctx context.Context, r *connect.Request[pb.ListFilesystemsRequest]) (*connect.Response[pb.ListFilesystemsResponse], error) {
	fss, err := h.svc.ListFilesystems(ctx, PrincipalFrom(ctx))
	if err != nil {
		return nil, err
	}
	out := &pb.ListFilesystemsResponse{}
	for _, f := range fss {
		out.Filesystems = append(out.Filesystems, pbFS(f))
	}
	return connect.NewResponse(out), nil
}

func (h *fsHandler) GetFilesystem(ctx context.Context, r *connect.Request[pb.GetFilesystemRequest]) (*connect.Response[pb.GetFilesystemResponse], error) {
	info, err := h.svc.GetFilesystem(ctx, PrincipalFrom(ctx), r.Msg.Name)
	if err != nil {
		return nil, err
	}
	out := &pb.GetFilesystemResponse{Filesystem: pbFS(info.Filesystem), NamedSnapshots: int32(info.Snapshots),
		HeadStats: &pb.Stats{Files: info.Head.Files, Dirs: info.Head.Dirs, Symlinks: info.Head.Symlinks, LogicalBytes: info.Head.LogicalBytes}}
	for _, b := range info.Branches {
		out.Branches = append(out.Branches, pbBranch(b))
	}
	for _, m := range info.Mounts {
		out.Mounts = append(out.Mounts, pbMount(m))
	}
	return connect.NewResponse(out), nil
}

func (h *fsHandler) DeleteFilesystem(ctx context.Context, r *connect.Request[pb.DeleteFilesystemRequest]) (*connect.Response[pb.DeleteFilesystemResponse], error) {
	return connect.NewResponse(&pb.DeleteFilesystemResponse{}), h.svc.DeleteFilesystem(ctx, PrincipalFrom(ctx), r.Msg.Name)
}

func (h *fsHandler) CloneFilesystem(ctx context.Context, r *connect.Request[pb.CloneFilesystemRequest]) (*connect.Response[pb.CreateFilesystemResponse], error) {
	f, sn, err := h.svc.CloneFilesystem(ctx, PrincipalFrom(ctx), r.Msg.Source, r.Msg.Ref, r.Msg.Name)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.CreateFilesystemResponse{Filesystem: pbFS(f), Initial: pbSnap(sn)}), nil
}

func (h *fsHandler) CreateBranch(ctx context.Context, r *connect.Request[pb.CreateBranchRequest]) (*connect.Response[pb.Branch], error) {
	b, err := h.svc.CreateBranch(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Name, r.Msg.From)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbBranch(b)), nil
}

func (h *fsHandler) ListBranches(ctx context.Context, r *connect.Request[pb.ListBranchesRequest]) (*connect.Response[pb.ListBranchesResponse], error) {
	bs, err := h.svc.ListBranches(ctx, PrincipalFrom(ctx), r.Msg.Filesystem)
	if err != nil {
		return nil, err
	}
	out := &pb.ListBranchesResponse{}
	for _, b := range bs {
		out.Branches = append(out.Branches, pbBranch(b))
	}
	return connect.NewResponse(out), nil
}

func (h *fsHandler) DeleteBranch(ctx context.Context, r *connect.Request[pb.DeleteBranchRequest]) (*connect.Response[pb.DeleteBranchResponse], error) {
	return connect.NewResponse(&pb.DeleteBranchResponse{}), h.svc.DeleteBranch(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Name, r.Msg.Force)
}

func (h *fsHandler) CreateSnapshot(ctx context.Context, r *connect.Request[pb.CreateSnapshotRequest]) (*connect.Response[pb.Snapshot], error) {
	sn, err := h.svc.CreateSnapshot(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Branch, r.Msg.Name, r.Msg.Message, r.Msg.Metadata)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbSnap(sn)), nil
}

func (h *fsHandler) ListSnapshots(ctx context.Context, r *connect.Request[pb.ListSnapshotsRequest]) (*connect.Response[pb.ListSnapshotsResponse], error) {
	ss, err := h.svc.ListSnapshots(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.All, int(r.Msg.Limit))
	if err != nil {
		return nil, err
	}
	out := &pb.ListSnapshotsResponse{}
	for _, s := range ss {
		out.Snapshots = append(out.Snapshots, pbSnap(s))
	}
	return connect.NewResponse(out), nil
}

func (h *fsHandler) DeleteSnapshot(ctx context.Context, r *connect.Request[pb.DeleteSnapshotRequest]) (*connect.Response[pb.DeleteSnapshotResponse], error) {
	return connect.NewResponse(&pb.DeleteSnapshotResponse{}), h.svc.DeleteSnapshot(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Ref)
}

func (h *fsHandler) Restore(ctx context.Context, r *connect.Request[pb.RestoreRequest]) (*connect.Response[pb.Branch], error) {
	b, err := h.svc.Restore(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Branch, r.Msg.Ref, optStr(r.Msg.ExpectedHead))
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbBranch(b)), nil
}

func (h *fsHandler) Promote(ctx context.Context, r *connect.Request[pb.PromoteRequest]) (*connect.Response[pb.Branch], error) {
	b, err := h.svc.Promote(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Source, r.Msg.Target, optStr(r.Msg.ExpectedHead))
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbBranch(b)), nil
}

func (h *fsHandler) Diff(ctx context.Context, r *connect.Request[pb.DiffRequest]) (*connect.Response[pb.DiffResponse], error) {
	ch, st, err := h.svc.Diff(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.RefA, r.Msg.FilesystemB, r.Msg.RefB,
		engine.DiffOptions{Expand: r.Msg.Expand, IgnoreMtime: r.Msg.IgnoreMtime})
	if err != nil {
		return nil, err
	}
	out := &pb.DiffResponse{DirsCompared: int32(st.DirsCompared), DirsSkipped: int32(st.DirsSkipped), EntriesSeen: int32(st.EntriesSeen)}
	for _, c := range ch {
		out.Changes = append(out.Changes, &pb.Change{Kind: string(c.Kind), Path: c.Path, OldPath: c.OldPath, Type: c.TypeStr,
			Fields: c.Fields, OldSize: c.OldSize, NewSize: c.NewSize})
	}
	return connect.NewResponse(out), nil
}

func (h *fsHandler) Conflicts(ctx context.Context, r *connect.Request[pb.ConflictsRequest]) (*connect.Response[pb.ConflictsResponse], error) {
	cs, err := h.svc.Conflicts(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Base, r.Msg.Ours, r.Msg.Theirs)
	if err != nil {
		return nil, err
	}
	out := &pb.ConflictsResponse{}
	for _, c := range cs {
		out.Conflicts = append(out.Conflicts, &pb.Conflict{Path: c.Path, Ours: string(c.Ours), Theirs: string(c.Theirs)})
	}
	return connect.NewResponse(out), nil
}

func (h *fsHandler) GarbageCollect(ctx context.Context, r *connect.Request[pb.GarbageCollectRequest]) (*connect.Response[pb.GarbageCollectResponse], error) {
	rep, err := h.svc.GC(ctx, PrincipalFrom(ctx), gc.Options{DryRun: r.Msg.DryRun, Grace: time.Duration(r.Msg.GraceSeconds) * time.Second,
		Quarantine: r.Msg.Quarantine, KeepCheckpoints: int(r.Msg.KeepCheckpoints)})
	if err != nil && rep == nil {
		return nil, err
	}
	b, _ := json.Marshal(rep)
	return connect.NewResponse(&pb.GarbageCollectResponse{ReportJson: string(b)}), err
}

func (h *fsHandler) Usage(ctx context.Context, r *connect.Request[pb.UsageRequest]) (*connect.Response[pb.UsageResponse], error) {
	if r.Msg.Filesystem != "" {
		u, err := h.svc.FilesystemUsage(ctx, PrincipalFrom(ctx), r.Msg.Filesystem)
		if err != nil {
			return nil, toConnect(err)
		}
		b, _ := json.Marshal(u)
		return connect.NewResponse(&pb.UsageResponse{UsageJson: string(b)}), nil
	}
	u, err := h.svc.Usage(ctx, PrincipalFrom(ctx))
	if err != nil {
		return nil, err
	}
	b, _ := json.Marshal(u)
	return connect.NewResponse(&pb.UsageResponse{UsageJson: string(b)}), nil
}

func (h *fsHandler) ResolveRef(ctx context.Context, r *connect.Request[pb.ResolveRefRequest]) (*connect.Response[pb.ResolveRefResponse], error) {
	p := PrincipalFrom(ctx)
	f, err := h.svc.Meta.GetFilesystem(ctx, p.Tenant, r.Msg.Filesystem)
	if err != nil {
		return nil, err
	}
	if err := p.Can(f.ID, meta.AccessRead); err != nil {
		return nil, err
	}
	rr, err := h.svc.ResolveRef(ctx, f, r.Msg.Ref)
	if err != nil {
		return nil, err
	}
	out := &pb.ResolveRefResponse{Filesystem: pbFS(f), Root: rr.Root.String(), SnapshotId: rr.SnapshotID}
	if rr.Branch != nil {
		out.Branch = pbBranch(*rr.Branch)
	}
	return connect.NewResponse(out), nil
}

// --- FileService -----------------------------------------------------------------

type fileHandler struct{ svc *service.Service }

func (h *fileHandler) Stat(ctx context.Context, r *connect.Request[pb.PathRequest]) (*connect.Response[pb.FileInfo], error) {
	fi, err := h.svc.Stat(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Ref, r.Msg.Path)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbInfo(fi)), nil
}

func (h *fileHandler) ListDir(ctx context.Context, r *connect.Request[pb.PathRequest]) (*connect.Response[pb.ListDirResponse], error) {
	fs, err := h.svc.ListDir(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Ref, r.Msg.Path)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbInfos(fs)), nil
}

const streamChunk = 1 << 20

func (h *fileHandler) ReadFile(ctx context.Context, r *connect.Request[pb.ReadFileRequest], st *connect.ServerStream[pb.ReadFileResponse]) error {
	p := PrincipalFrom(ctx)
	off, remaining := r.Msg.Offset, r.Msg.Length
	first := true
	for {
		n := int64(streamChunk)
		if remaining > 0 {
			n = min(n, remaining)
		}
		data, fi, err := h.svc.ReadFile(ctx, p, r.Msg.Filesystem, r.Msg.Ref, r.Msg.Path, off, n)
		if err != nil {
			return err
		}
		msg := &pb.ReadFileResponse{Data: data}
		if first {
			msg.Info = pbInfo(fi)
			first = false
		}
		if err := st.Send(msg); err != nil {
			return err
		}
		off += int64(len(data))
		if remaining > 0 {
			remaining -= int64(len(data))
		}
		if len(data) == 0 || off >= int64(fi.Size) || (r.Msg.Length > 0 && remaining <= 0) {
			return nil
		}
	}
}

func (h *fileHandler) WriteFile(ctx context.Context, r *connect.Request[pb.WriteFileRequest]) (*connect.Response[pb.MutationResult], error) {
	m := r.Msg
	res, err := h.svc.WriteFile(ctx, PrincipalFrom(ctx), m.Filesystem, m.Branch, m.Path, bytes.NewReader(m.Data), service.WriteArgs{
		Mode: m.Mode, MkdirAll: m.MkdirAll, Append: m.Append, Exclusive: m.Exclusive, ExpectedGeneration: m.ExpectedGeneration,
		ExpectedVersion: m.ExpectedVersion, Message: m.Message})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbMut(res)), nil
}

func (h *fileHandler) Mkdir(ctx context.Context, r *connect.Request[pb.MkdirRequest]) (*connect.Response[pb.MutationResult], error) {
	res, err := h.svc.Mkdir(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Branch, r.Msg.Path, r.Msg.Parents, r.Msg.Mode)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbMut(res)), nil
}

func (h *fileHandler) Remove(ctx context.Context, r *connect.Request[pb.RemoveRequest]) (*connect.Response[pb.MutationResult], error) {
	res, err := h.svc.Remove(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Branch, r.Msg.Path, r.Msg.Recursive, r.Msg.ExpectedGeneration)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbMut(res)), nil
}

func (h *fileHandler) Rename(ctx context.Context, r *connect.Request[pb.RenameRequest]) (*connect.Response[pb.MutationResult], error) {
	res, err := h.svc.Rename(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Branch, r.Msg.From, r.Msg.To, r.Msg.NoReplace, r.Msg.ExpectedGeneration)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbMut(res)), nil
}

func (h *fileHandler) Symlink(ctx context.Context, r *connect.Request[pb.SymlinkRequest]) (*connect.Response[pb.MutationResult], error) {
	res, err := h.svc.Symlink(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Branch, r.Msg.Path, r.Msg.Target)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbMut(res)), nil
}

func (h *fileHandler) Glob(ctx context.Context, r *connect.Request[pb.GlobRequest]) (*connect.Response[pb.ListDirResponse], error) {
	fs, err := h.svc.Glob(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Ref, r.Msg.Pattern, int(r.Msg.Limit))
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbInfos(fs)), nil
}

func (h *fileHandler) SearchPaths(ctx context.Context, r *connect.Request[pb.SearchPathsRequest]) (*connect.Response[pb.ListDirResponse], error) {
	fs, err := h.svc.SearchPaths(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Ref, r.Msg.Root, r.Msg.Regex, int(r.Msg.Limit))
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbInfos(fs)), nil
}

func (h *fileHandler) Grep(ctx context.Context, r *connect.Request[pb.GrepRequest]) (*connect.Response[pb.GrepResponse], error) {
	ms, err := h.svc.Grep(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Ref, r.Msg.Root, r.Msg.Regex, r.Msg.Glob, int(r.Msg.Limit))
	if err != nil {
		return nil, err
	}
	out := &pb.GrepResponse{}
	for _, m := range ms {
		out.Matches = append(out.Matches, &pb.GrepMatch{Path: m.Path, Line: int32(m.Line), Text: m.Text})
	}
	return connect.NewResponse(out), nil
}

func (h *fileHandler) Watch(ctx context.Context, r *connect.Request[pb.WatchRequest], st *connect.ServerStream[pb.WatchEvent]) error {
	return h.svc.Watch(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Branch, r.Msg.Prefix, func(e engine.Event) error {
		return st.Send(&pb.WatchEvent{Path: e.Path, Op: string(e.Op)})
	})
}

// --- SessionService -----------------------------------------------------------------

type sessionHandler struct{ svc *service.Service }

func (h *sessionHandler) AcquireLease(ctx context.Context, r *connect.Request[pb.AcquireLeaseRequest]) (*connect.Response[pb.LeaseResponse], error) {
	l, b, err := h.svc.AcquireLease(ctx, PrincipalFrom(ctx), r.Msg.Filesystem, r.Msg.Branch, r.Msg.Holder, r.Msg.Mode)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.LeaseResponse{FsId: l.FsID, Branch: l.Branch, Holder: l.Holder, Token: l.Token,
		ExpiresUnixMs: ms(l.Expires), Head: pbBranch(b), TtlMs: h.svc.Config().LeaseTTL.Milliseconds()}), nil
}

func (h *sessionHandler) RenewLease(ctx context.Context, r *connect.Request[pb.LeaseRef]) (*connect.Response[pb.LeaseResponse], error) {
	l, err := h.svc.RenewLease(ctx, PrincipalFrom(ctx), r.Msg.FsId, r.Msg.Branch, r.Msg.Token)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.LeaseResponse{FsId: l.FsID, Branch: l.Branch, Holder: l.Holder, Token: l.Token,
		ExpiresUnixMs: ms(l.Expires), TtlMs: h.svc.Config().LeaseTTL.Milliseconds()}), nil
}

func (h *sessionHandler) ReleaseLease(ctx context.Context, r *connect.Request[pb.LeaseRef]) (*connect.Response[pb.Empty], error) {
	return connect.NewResponse(&pb.Empty{}), h.svc.ReleaseLease(ctx, PrincipalFrom(ctx), r.Msg.FsId, r.Msg.Branch, r.Msg.Token)
}

func (h *sessionHandler) CommitTicket(ctx context.Context, r *connect.Request[pb.CommitTicketRequest]) (*connect.Response[pb.CommitTicketResponse], error) {
	if err := PrincipalFrom(ctx).Can(r.Msg.FsId, meta.AccessWrite); err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.CommitTicketResponse{Ticket: h.svc.CommitTicket(r.Msg.FsId, r.Msg.Branch)}), nil
}

func (h *sessionHandler) Publish(ctx context.Context, r *connect.Request[pb.PublishRequest]) (*connect.Response[pb.PublishResponse], error) {
	root, err := core.ParseHash(r.Msg.Root)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	res, err := h.svc.Publish(ctx, PrincipalFrom(ctx), service.PublishArgs{FsID: r.Msg.FsId, Branch: r.Msg.Branch, Token: r.Msg.Token,
		Holder: r.Msg.Holder, ExpectedHead: r.Msg.ExpectedHead, Ticket: r.Msg.Ticket, Root: root, Name: optStr(r.Msg.Name),
		Kind: r.Msg.Kind, Message: r.Msg.Message, Metadata: r.Msg.Metadata})
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.PublishResponse{Snapshot: pbSnap(res.Snapshot), Generation: res.Generation}), nil
}

func (h *sessionHandler) RegisterMount(ctx context.Context, r *connect.Request[pb.RegisterMountRequest]) (*connect.Response[pb.Mount], error) {
	root, err := core.ParseHash(r.Msg.Root)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	m := meta.Mount{ClientID: r.Msg.ClientId, FsID: r.Msg.FsId, Branch: optStr(r.Msg.Branch), SnapshotID: optStr(r.Msg.SnapshotId),
		Root: root, Mode: r.Msg.Mode, ReadOnly: r.Msg.ReadOnly}
	out, err := h.svc.RegisterMount(ctx, PrincipalFrom(ctx), m, r.Msg.ClientName, r.Msg.ClientKind)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(pbMount(out)), nil
}

func (h *sessionHandler) HeartbeatMount(ctx context.Context, r *connect.Request[pb.HeartbeatMountRequest]) (*connect.Response[pb.Empty], error) {
	root, err := core.ParseHash(r.Msg.Root)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	return connect.NewResponse(&pb.Empty{}), h.svc.Meta.HeartbeatMount(ctx, r.Msg.MountId, root)
}

func (h *sessionHandler) Unmount(ctx context.Context, r *connect.Request[pb.UnmountRequest]) (*connect.Response[pb.Empty], error) {
	return connect.NewResponse(&pb.Empty{}), h.svc.Meta.DeleteMount(ctx, r.Msg.MountId)
}

func (h *sessionHandler) objs(ctx context.Context) objects.API {
	return h.svc.ObjectsAPI(PrincipalFrom(ctx).Tenant, true)
}

func hashes(bs [][]byte) ([]core.Hash, error) {
	out := make([]core.Hash, len(bs))
	for i, b := range bs {
		h, err := core.HashFromBytes(b)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		out[i] = h
	}
	return out, nil
}

func (h *sessionHandler) LookupObjects(ctx context.Context, r *connect.Request[pb.LookupObjectsRequest]) (*connect.Response[pb.LookupObjectsResponse], error) {
	if err := PrincipalFrom(ctx).Can(scopeAny(ctx), meta.AccessRead); err != nil {
		return nil, err
	}
	hs, err := hashes(r.Msg.Hashes)
	if err != nil {
		return nil, err
	}
	got, err := h.objs(ctx).Lookup(ctx, hs)
	if err != nil {
		return nil, err
	}
	out := &pb.LookupObjectsResponse{}
	for hh, l := range got {
		ol := &pb.ObjectLocation{Hash: hh.Bytes(), Kind: uint32(l.Kind), Size: l.Ref.Size, Stored: l.Ref.Stored, Off: l.Ref.Off}
		if l.Ref.Packed() {
			ol.Pack = l.Ref.Pack.Bytes()
		}
		out.Found = append(out.Found, ol)
	}
	return connect.NewResponse(out), nil
}

// scopeAny returns the principal's filesystem scope (object operations are
// tenant-scoped; a scoped token is allowed for its own filesystem).
func scopeAny(ctx context.Context) string {
	p := PrincipalFrom(ctx)
	if p.FsID != nil {
		return *p.FsID
	}
	return ""
}

func (h *sessionHandler) PutObjects(ctx context.Context, r *connect.Request[pb.PutObjectsRequest]) (*connect.Response[pb.Empty], error) {
	if err := PrincipalFrom(ctx).Can(scopeAny(ctx), meta.AccessWrite); err != nil {
		return nil, err
	}
	objs := make([]objects.Object, len(r.Msg.Objects))
	for i, o := range r.Msg.Objects {
		hh, err := core.HashFromBytes(o.Hash)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		objs[i] = objects.Object{Hash: hh, Kind: objects.Kind(o.Kind), Size: o.Size, Data: o.Data}
	}
	err := h.objs(ctx).Put(ctx, objs)
	if errors.Is(err, core.ErrIntegrity) {
		return nil, connect.NewError(connect.CodeDataLoss, err)
	}
	return connect.NewResponse(&pb.Empty{}), err
}

func (h *sessionHandler) PutPack(ctx context.Context, r *connect.Request[pb.PutPackRequest]) (*connect.Response[pb.Empty], error) {
	if err := PrincipalFrom(ctx).Can(scopeAny(ctx), meta.AccessWrite); err != nil {
		return nil, err
	}
	id, err := core.HashFromBytes(r.Msg.Id)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	err = h.objs(ctx).PutPack(ctx, id, r.Msg.Data)
	if errors.Is(err, core.ErrIntegrity) || errors.Is(err, objects.ErrBadPack) {
		return nil, connect.NewError(connect.CodeDataLoss, err)
	}
	return connect.NewResponse(&pb.Empty{}), err
}

func (h *sessionHandler) GetObject(ctx context.Context, r *connect.Request[pb.GetObjectRequest]) (*connect.Response[pb.GetObjectResponse], error) {
	if err := PrincipalFrom(ctx).Can(scopeAny(ctx), meta.AccessRead); err != nil {
		return nil, err
	}
	hh, err := core.HashFromBytes(r.Msg.Hash)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	b, err := h.objs(ctx).Get(ctx, hh)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.GetObjectResponse{Data: b}), nil
}

func (h *sessionHandler) GetPackRange(ctx context.Context, r *connect.Request[pb.GetPackRangeRequest]) (*connect.Response[pb.GetObjectResponse], error) {
	if err := PrincipalFrom(ctx).Can(scopeAny(ctx), meta.AccessRead); err != nil {
		return nil, err
	}
	hh, err := core.HashFromBytes(r.Msg.Pack)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if r.Msg.Length <= 0 || r.Msg.Length > 64<<20 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid range length"))
	}
	b, err := h.objs(ctx).GetPackRange(ctx, hh, r.Msg.Offset, r.Msg.Length)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&pb.GetObjectResponse{Data: b}), nil
}
