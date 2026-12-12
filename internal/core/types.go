package core

import (
	"sort"
)

// FileType is the POSIX file type of an inode.
type FileType uint8

const (
	TypeUnknown FileType = iota
	TypeReg
	TypeDir
	TypeSymlink
	TypeFifo
	TypeSock
	TypeChar
	TypeBlock
)

func (t FileType) String() string {
	switch t {
	case TypeReg:
		return "file"
	case TypeDir:
		return "dir"
	case TypeSymlink:
		return "symlink"
	case TypeFifo:
		return "fifo"
	case TypeSock:
		return "socket"
	case TypeChar:
		return "chardev"
	case TypeBlock:
		return "blockdev"
	}
	return "unknown"
}

// Ino is a stable inode number. Inode numbers are stable within a
// filesystem lineage: a branch forked from a snapshot inherits the
// snapshot's inode numbers.
type Ino uint64

// RootIno is the inode number of every filesystem's root directory.
const RootIno Ino = 1

// Ref locates one immutable object: a data chunk or a metadata object.
//
// Hash is the SHA-256 of the object's logical (uncompressed) bytes and is
// the unit of deduplication and integrity checking. If Pack is non-zero the
// object is stored as a frame inside the pack object Pack at
// [Off, Off+Stored); otherwise it is a standalone object addressed by Hash.
// Embedding the location in every reference means readers never consult an
// index, and garbage collection can compute pack liveness from the trees.
type Ref struct {
	Hash   Hash
	Size   uint32 // logical (uncompressed) size
	Stored uint32 // size of the stored frame (compression flag + payload)
	Pack   Hash
	Off    uint64
}

// Packed reports whether the chunk lives inside a pack object.
func (c Ref) Packed() bool { return !c.Pack.IsZero() }

// Extent maps a logical byte range of a file onto a chunk. Byte ranges of
// a file not covered by any extent are holes and read as zeros.
type Extent struct {
	Off   uint64 // logical file offset
	Chunk Ref
}

// End returns the logical end offset of the extent.
func (e Extent) End() uint64 { return e.Off + uint64(e.Chunk.Size) }

// Content describes the bytes of a regular file. Exactly one representation
// is used: Inline for tiny files, Extents for chunked files, or Manifest
// (the address of a Manifest object) when the extent list is large.
type Content struct {
	Inline   []byte
	Extents  []Extent
	Manifest Ref
}

// Xattr is one extended attribute.
type Xattr struct {
	Name  string
	Value []byte
}

// Attr holds the inode attributes that are persisted in immutable metadata.
type Attr struct {
	Ino   Ino
	Type  FileType
	Mode  uint32 // permission and setuid/setgid/sticky bits (07777)
	Uid   uint32
	Gid   uint32
	Size  uint64
	Nlink uint32 // for regular files; directories derive nlink
	Mtime int64  // unix nanos
	Ctime int64  // unix nanos
	// Atime is persisted only when explicitly set (utimensat/touch -a);
	// reads never update it (noatime semantics). 0 = unset, reported as
	// Mtime.
	Atime  int64
	Rdev   uint32
	Target string // symlink target
	Xattrs []Xattr
}

// Entry is one directory entry in an immutable directory node. For ordinary
// inodes the entry embeds the full inode (attributes, content and, for
// directories, the subtree address) so that a directory node's hash covers
// its whole subtree. Inodes with more than one link store their attributes
// and content in the root's link table instead, and the entry only records
// the name, inode number and type (Linked = true).
type Entry struct {
	Name    string
	Attr    Attr
	Linked  bool
	Content Content // TypeReg only
	Subtree Ref     // TypeDir only: the child DirNode
}

// DirNode is an immutable directory: its entries sorted by name.
type DirNode struct {
	Entries []Entry
}

// Sort orders entries by name, as required for deterministic encoding.
func (d *DirNode) Sort() {
	sort.Slice(d.Entries, func(i, j int) bool { return d.Entries[i].Name < d.Entries[j].Name })
}

// Find returns the index of name in a sorted DirNode, or -1.
func (d *DirNode) Find(name string) int {
	i := sort.Search(len(d.Entries), func(i int) bool { return d.Entries[i].Name >= name })
	if i < len(d.Entries) && d.Entries[i].Name == name {
		return i
	}
	return -1
}

// LinkedInode is a multiply-linked inode stored in the root's link table.
type LinkedInode struct {
	Attr    Attr
	Content Content
}

// LinkTable holds all multiply-linked inodes of a version, sorted by Ino.
type LinkTable struct {
	Inodes []LinkedInode
}

func (l *LinkTable) Sort() {
	sort.Slice(l.Inodes, func(i, j int) bool { return l.Inodes[i].Attr.Ino < l.Inodes[j].Attr.Ino })
}

// Manifest is a large file's extent list stored as its own object.
type Manifest struct {
	Extents []Extent
}

// Stats summarises a filesystem version. They are computed incrementally at
// commit time and allow logical-vs-physical size reporting without a scan.
type Stats struct {
	Files        uint64
	Dirs         uint64
	Symlinks     uint64
	LogicalBytes uint64
}

// Root is the immutable top-level object of one filesystem version.
type Root struct {
	RootAttr Attr // attributes of the root directory
	Tree     Ref  // DirNode of the root directory
	Links    Ref  // LinkTable, zero Hash if no multiply-linked inodes
	NextIno  Ino
	Stats    Stats
	Parent   Hash // previous root in this lineage, zero for the first
	Time     int64
}
