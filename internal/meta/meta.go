// Package meta defines the resource metadata model (tenants, filesystems,
// branches, snapshots, leases, clients, mounts) and its PostgreSQL store.
package meta

import (
	"errors"
	"time"

	"agentfs/internal/core"
)

var (
	ErrNotFound    = errors.New("not found")
	ErrExists      = errors.New("already exists")
	ErrConflict    = errors.New("head changed (compare-and-swap failed)")
	ErrLeaseHeld   = errors.New("branch is leased by another writer")
	ErrStaleWriter = errors.New("stale writer: fencing token superseded")
	ErrForbidden   = errors.New("forbidden")
	ErrQuota       = errors.New("quota exceeded")
	ErrCommitSlow  = errors.New("commit exceeded GC grace window; retry")
)

type Tenant struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	QuotaBytes     *int64 `json:"quota_bytes,omitempty"`
	MaxFilesystems *int   `json:"max_filesystems,omitempty"`
}

// Access levels, ordered.
const (
	AccessRead  = "read"
	AccessWrite = "write"
	AccessAdmin = "admin"
)

func AccessRank(a string) int {
	switch a {
	case AccessRead:
		return 1
	case AccessWrite:
		return 2
	case AccessAdmin:
		return 3
	}
	return 0
}

type Token struct {
	TenantID string  `json:"tenant_id"`
	Name     string  `json:"name"`
	Access   string  `json:"access"`
	FsID     *string `json:"fs_id,omitempty"`
}

// FSConfig is per-filesystem configuration stored as JSON.
type FSConfig struct {
	Chunker       string `json:"chunker,omitempty"` // e.g. "fastcdc:1M"
	InlineMax     int    `json:"inline_max,omitempty"`
	PackThreshold int    `json:"pack_threshold,omitempty"`
	Compress      *bool  `json:"compress,omitempty"`
	// Retention for unnamed checkpoints.
	KeepCheckpoints int   `json:"keep_checkpoints,omitempty"`
	MaxFileSize     int64 `json:"max_file_size,omitempty"`
}

type Filesystem struct {
	ID            string    `json:"id"`
	TenantID      string    `json:"tenant_id"`
	Name          string    `json:"name"`
	State         string    `json:"state"`
	Config        FSConfig  `json:"config"`
	DefaultBranch string    `json:"default_branch"`
	ClonedFrom    *string   `json:"cloned_from,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

type Snapshot struct {
	ID           string            `json:"id"`
	FsID         string            `json:"fs_id"`
	Name         *string           `json:"name,omitempty"`
	Root         core.Hash         `json:"root"`
	ParentID     *string           `json:"parent_id,omitempty"`
	Kind         string            `json:"kind"`
	Branch       string            `json:"branch,omitempty"`
	Author       string            `json:"author,omitempty"`
	Message      string            `json:"message,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
	LogicalBytes int64             `json:"logical_bytes"`
	Files        int64             `json:"files"`
	CreatedAt    time.Time         `json:"created_at"`
}

type Branch struct {
	FsID         string     `json:"fs_id"`
	Name         string     `json:"name"`
	HeadID       string     `json:"head_id"`
	HeadRoot     core.Hash  `json:"head_root"`
	Generation   int64      `json:"generation"`
	Fence        int64      `json:"fence"`
	LeaseHolder  *string    `json:"lease_holder,omitempty"`
	LeaseToken   *int64     `json:"lease_token,omitempty"`
	LeaseExpires *time.Time `json:"lease_expires,omitempty"`
	LeaseMode    *string    `json:"lease_mode,omitempty"`
	CreatedFrom  *string    `json:"created_from,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

// LeaseActive reports whether the branch is currently leased.
func (b *Branch) LeaseActive(now time.Time) bool {
	return b.LeaseHolder != nil && b.LeaseExpires != nil && b.LeaseExpires.After(now)
}

type Lease struct {
	FsID    string    `json:"fs_id"`
	Branch  string    `json:"branch"`
	Holder  string    `json:"holder"`
	Token   int64     `json:"token"`
	Expires time.Time `json:"expires"`
	Mode    string    `json:"mode"`
}

type Client struct {
	ID       string    `json:"id"`
	TenantID string    `json:"tenant_id"`
	Name     string    `json:"name"`
	Kind     string    `json:"kind"`
	LastSeen time.Time `json:"last_seen"`
}

type Mount struct {
	ID         string    `json:"id"`
	ClientID   string    `json:"client_id"`
	FsID       string    `json:"fs_id"`
	Branch     *string   `json:"branch,omitempty"`
	SnapshotID *string   `json:"snapshot_id,omitempty"`
	Root       core.Hash `json:"root"`
	Mode       string    `json:"mode"`
	ReadOnly   bool      `json:"read_only"`
	CreatedAt  time.Time `json:"created_at"`
	Heartbeat  time.Time `json:"heartbeat_at"`
}

// PublishRequest is a compare-and-swap of a branch head.
type PublishRequest struct {
	FsID   string
	Branch string
	// Exactly one of ExpectedHead / ExpectedGeneration may be set (or
	// neither for an unconditional publish, used only by admin restore).
	ExpectedHead       *string
	ExpectedGeneration *int64
	// Fencing token from the writer's lease (0 = no lease).
	Token  int64
	Holder string
	// Root and its statistics.
	Root            core.Hash
	Stats           core.Stats
	Kind            string
	Name            *string
	Author, Message string
	Metadata        map[string]string
	// StartedAt is when the commit first touched objects; the publish is
	// rejected if it is older than the GC grace window.
	StartedAt time.Time
	MaxAge    time.Duration
}

type PublishResult struct {
	Snapshot   Snapshot `json:"snapshot"`
	Generation int64    `json:"generation"`
}

type GCRun struct {
	ID           int64      `json:"id"`
	TenantID     string     `json:"tenant_id"`
	DryRun       bool       `json:"dry_run"`
	StartedAt    time.Time  `json:"started_at"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
	Roots        int64      `json:"roots"`
	LiveObjects  int64      `json:"live_objects"`
	LivePacks    int64      `json:"live_packs"`
	SweptObjects int64      `json:"swept_objects"`
	SweptBytes   int64      `json:"swept_bytes"`
	Quarantined  int64      `json:"quarantined"`
	Error        *string    `json:"error,omitempty"`
}
