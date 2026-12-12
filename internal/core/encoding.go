package core

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Object kinds. The first byte of every metadata object's logical bytes is
// its kind, which separates hash domains between object types.
const (
	KindDir      byte = 'D'
	KindRoot     byte = 'R'
	KindLinks    byte = 'L'
	KindManifest byte = 'M'
)

const encVersion = 1

// Limits that protect decoders from malicious or corrupt metadata.
const (
	MaxNameLen    = 255
	MaxTargetLen  = 4096
	MaxEntries    = 1 << 22
	MaxExtents    = 1 << 24
	MaxXattrs     = 256
	MaxXattrValue = 64 << 10
	MaxInline     = 64 << 10
)

var ErrCorrupt = errors.New("corrupt metadata object")

type enc struct{ b []byte }

func (e *enc) u8(v byte)      { e.b = append(e.b, v) }
func (e *enc) uv(v uint64)    { e.b = binary.AppendUvarint(e.b, v) }
func (e *enc) sv(v int64)     { e.b = binary.AppendVarint(e.b, v) }
func (e *enc) bytes(v []byte) { e.uv(uint64(len(v))); e.b = append(e.b, v...) }
func (e *enc) str(v string)   { e.uv(uint64(len(v))); e.b = append(e.b, v...) }
func (e *enc) hash(h Hash)    { e.b = append(e.b, h[:]...) }

type dec struct {
	b   []byte
	err error
}

func (d *dec) fail() {
	if d.err == nil {
		d.err = ErrCorrupt
	}
}
func (d *dec) u8() byte {
	if d.err != nil || len(d.b) < 1 {
		d.fail()
		return 0
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v
}
func (d *dec) uv() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}
func (d *dec) sv() int64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.b = d.b[n:]
	return v
}
func (d *dec) bytesMax(max int) []byte {
	n := d.uv()
	if d.err != nil || n > uint64(max) || n > uint64(len(d.b)) {
		d.fail()
		return nil
	}
	v := make([]byte, n)
	copy(v, d.b[:n])
	d.b = d.b[n:]
	return v
}
func (d *dec) strMax(max int) string { return string(d.bytesMax(max)) }
func (d *dec) hash() Hash {
	var h Hash
	if d.err != nil || len(d.b) < HashSize {
		d.fail()
		return h
	}
	copy(h[:], d.b[:HashSize])
	d.b = d.b[HashSize:]
	return h
}
func (d *dec) count(max int) int {
	n := d.uv()
	if n > uint64(max) {
		d.fail()
		return 0
	}
	return int(n)
}

// attrHasAtime flags (in the type byte) that an explicit atime follows.
// Trees written before atime support decode unchanged.
const attrHasAtime = 0x80

func (e *enc) attr(a *Attr) {
	e.uv(uint64(a.Ino))
	t := byte(a.Type)
	if a.Atime != 0 {
		t |= attrHasAtime
	}
	e.u8(t)
	e.uv(uint64(a.Mode))
	e.uv(uint64(a.Uid))
	e.uv(uint64(a.Gid))
	e.uv(a.Size)
	e.uv(uint64(a.Nlink))
	e.sv(a.Mtime)
	e.sv(a.Ctime)
	if a.Atime != 0 {
		e.sv(a.Atime)
	}
	e.uv(uint64(a.Rdev))
	e.str(a.Target)
	e.uv(uint64(len(a.Xattrs)))
	for _, x := range a.Xattrs {
		e.str(x.Name)
		e.bytes(x.Value)
	}
}

func (d *dec) attr(a *Attr) {
	a.Ino = Ino(d.uv())
	t := d.u8()
	a.Type = FileType(t &^ attrHasAtime)
	a.Mode = uint32(d.uv())
	a.Uid = uint32(d.uv())
	a.Gid = uint32(d.uv())
	a.Size = d.uv()
	a.Nlink = uint32(d.uv())
	a.Mtime = d.sv()
	a.Ctime = d.sv()
	if t&attrHasAtime != 0 {
		if a.Atime = d.sv(); a.Atime == 0 {
			d.fail() // non-canonical
		}
	}
	a.Rdev = uint32(d.uv())
	a.Target = d.strMax(MaxTargetLen)
	n := d.count(MaxXattrs)
	if n > 0 {
		a.Xattrs = make([]Xattr, n)
		for i := range a.Xattrs {
			a.Xattrs[i].Name = d.strMax(MaxNameLen)
			a.Xattrs[i].Value = d.bytesMax(MaxXattrValue)
		}
	}
	if a.Type == TypeUnknown || a.Type > TypeBlock {
		d.fail()
	}
}

func (e *enc) ref(c *Ref) {
	e.hash(c.Hash)
	e.uv(uint64(c.Size))
	e.uv(uint64(c.Stored))
	if c.Pack.IsZero() {
		e.u8(0)
	} else {
		e.u8(1)
		e.hash(c.Pack)
		e.uv(c.Off)
	}
}

func (d *dec) ref(c *Ref) {
	c.Hash = d.hash()
	c.Size = uint32(d.uv())
	c.Stored = uint32(d.uv())
	switch d.u8() {
	case 0:
	case 1:
		c.Pack = d.hash()
		c.Off = d.uv()
	default:
		d.fail()
	}
}

func (e *enc) extents(xs []Extent) {
	e.uv(uint64(len(xs)))
	var prev uint64
	for i := range xs {
		// Offsets are delta-encoded; extents are sorted and non-overlapping.
		e.uv(xs[i].Off - prev)
		e.ref(&xs[i].Chunk)
		prev = xs[i].End()
	}
}

func (d *dec) extents() []Extent {
	n := d.count(MaxExtents)
	if n == 0 {
		return nil
	}
	xs := make([]Extent, n)
	var prev uint64
	for i := range xs {
		xs[i].Off = prev + d.uv()
		d.ref(&xs[i].Chunk)
		prev = xs[i].End()
		if d.err != nil {
			return nil
		}
	}
	return xs
}

const (
	contentNone     = 0
	contentInline   = 1
	contentExtents  = 2
	contentManifest = 3
)

func (e *enc) content(c *Content) {
	switch {
	case !c.Manifest.Hash.IsZero():
		e.u8(contentManifest)
		e.ref(&c.Manifest)
	case len(c.Extents) > 0:
		e.u8(contentExtents)
		e.extents(c.Extents)
	case len(c.Inline) > 0:
		e.u8(contentInline)
		e.bytes(c.Inline)
	default:
		e.u8(contentNone)
	}
}

func (d *dec) content(c *Content) {
	switch d.u8() {
	case contentNone:
	case contentInline:
		c.Inline = d.bytesMax(MaxInline)
	case contentExtents:
		c.Extents = d.extents()
	case contentManifest:
		d.ref(&c.Manifest)
	default:
		d.fail()
	}
}

// EncodeDir returns the logical bytes of a DirNode. Entries must be sorted.
func EncodeDir(n *DirNode) []byte {
	e := &enc{b: make([]byte, 0, 64+len(n.Entries)*64)}
	e.u8(KindDir)
	e.u8(encVersion)
	e.uv(uint64(len(n.Entries)))
	for i := range n.Entries {
		en := &n.Entries[i]
		e.str(en.Name)
		if en.Linked {
			e.u8(1)
			e.uv(uint64(en.Attr.Ino))
			e.u8(byte(en.Attr.Type))
			continue
		}
		e.u8(0)
		e.attr(&en.Attr)
		switch en.Attr.Type {
		case TypeReg:
			e.content(&en.Content)
		case TypeDir:
			e.ref(&en.Subtree)
		}
	}
	return e.b
}

// DecodeDir parses and validates a DirNode.
func DecodeDir(b []byte) (*DirNode, error) {
	d := &dec{b: b}
	if d.u8() != KindDir || d.u8() != encVersion {
		return nil, fmt.Errorf("%w: not a dir node", ErrCorrupt)
	}
	n := d.count(MaxEntries)
	node := &DirNode{Entries: make([]Entry, n)}
	prev := ""
	for i := 0; i < n && d.err == nil; i++ {
		en := &node.Entries[i]
		en.Name = d.strMax(MaxNameLen)
		if err := ValidateName(en.Name); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		if i > 0 && en.Name <= prev {
			return nil, fmt.Errorf("%w: entries not sorted/unique", ErrCorrupt)
		}
		prev = en.Name
		switch d.u8() {
		case 1:
			en.Linked = true
			en.Attr.Ino = Ino(d.uv())
			en.Attr.Type = FileType(d.u8())
		case 0:
			d.attr(&en.Attr)
			switch en.Attr.Type {
			case TypeReg:
				d.content(&en.Content)
			case TypeDir:
				d.ref(&en.Subtree)
			}
		default:
			d.fail()
		}
	}
	if d.err != nil {
		return nil, d.err
	}
	if len(d.b) != 0 {
		return nil, fmt.Errorf("%w: trailing bytes", ErrCorrupt)
	}
	return node, nil
}

// EncodeRoot returns the logical bytes of a Root.
func EncodeRoot(r *Root) []byte {
	e := &enc{}
	e.u8(KindRoot)
	e.u8(encVersion)
	e.attr(&r.RootAttr)
	e.ref(&r.Tree)
	e.ref(&r.Links)
	e.uv(uint64(r.NextIno))
	e.uv(r.Stats.Files)
	e.uv(r.Stats.Dirs)
	e.uv(r.Stats.Symlinks)
	e.uv(r.Stats.LogicalBytes)
	e.hash(r.Parent)
	e.sv(r.Time)
	return e.b
}

// DecodeRoot parses a Root.
func DecodeRoot(b []byte) (*Root, error) {
	d := &dec{b: b}
	if d.u8() != KindRoot || d.u8() != encVersion {
		return nil, fmt.Errorf("%w: not a root", ErrCorrupt)
	}
	r := &Root{}
	d.attr(&r.RootAttr)
	d.ref(&r.Tree)
	d.ref(&r.Links)
	r.NextIno = Ino(d.uv())
	r.Stats.Files = d.uv()
	r.Stats.Dirs = d.uv()
	r.Stats.Symlinks = d.uv()
	r.Stats.LogicalBytes = d.uv()
	r.Parent = d.hash()
	r.Time = d.sv()
	if d.err != nil {
		return nil, d.err
	}
	if r.RootAttr.Type != TypeDir {
		return nil, fmt.Errorf("%w: root is not a directory", ErrCorrupt)
	}
	return r, nil
}

// EncodeLinks returns the logical bytes of a LinkTable (sorted by Ino).
func EncodeLinks(l *LinkTable) []byte {
	e := &enc{}
	e.u8(KindLinks)
	e.u8(encVersion)
	e.uv(uint64(len(l.Inodes)))
	for i := range l.Inodes {
		e.attr(&l.Inodes[i].Attr)
		e.content(&l.Inodes[i].Content)
	}
	return e.b
}

// DecodeLinks parses a LinkTable.
func DecodeLinks(b []byte) (*LinkTable, error) {
	d := &dec{b: b}
	if d.u8() != KindLinks || d.u8() != encVersion {
		return nil, fmt.Errorf("%w: not a link table", ErrCorrupt)
	}
	n := d.count(MaxEntries)
	l := &LinkTable{Inodes: make([]LinkedInode, n)}
	for i := 0; i < n && d.err == nil; i++ {
		d.attr(&l.Inodes[i].Attr)
		d.content(&l.Inodes[i].Content)
	}
	if d.err != nil {
		return nil, d.err
	}
	return l, nil
}

// EncodeManifest returns the logical bytes of a Manifest.
func EncodeManifest(m *Manifest) []byte {
	e := &enc{}
	e.u8(KindManifest)
	e.u8(encVersion)
	e.extents(m.Extents)
	return e.b
}

// DecodeManifest parses a Manifest.
func DecodeManifest(b []byte) (*Manifest, error) {
	d := &dec{b: b}
	if d.u8() != KindManifest || d.u8() != encVersion {
		return nil, fmt.Errorf("%w: not a manifest", ErrCorrupt)
	}
	m := &Manifest{Extents: d.extents()}
	if d.err != nil {
		return nil, d.err
	}
	return m, nil
}

// ValidateName rejects names that could cause path traversal or are not
// valid single path components.
func ValidateName(name string) error {
	if name == "" || name == "." || name == ".." || len(name) > MaxNameLen {
		return fmt.Errorf("invalid name %q", name)
	}
	for i := 0; i < len(name); i++ {
		if name[i] == '/' || name[i] == 0 {
			return fmt.Errorf("invalid name %q", name)
		}
	}
	return nil
}

// ObjectRefs returns the addresses directly referenced by a metadata
// object's logical bytes. It is used by garbage collection and integrity
// checks and must stay in sync with the encoders above.
func ObjectRefs(b []byte) (children []Ref, chunks []Ref, err error) {
	if len(b) == 0 {
		return nil, nil, ErrCorrupt
	}
	addContent := func(c *Content) {
		if !c.Manifest.Hash.IsZero() {
			children = append(children, c.Manifest)
		}
		for _, x := range c.Extents {
			chunks = append(chunks, x.Chunk)
		}
	}
	switch b[0] {
	case KindDir:
		n, err := DecodeDir(b)
		if err != nil {
			return nil, nil, err
		}
		for i := range n.Entries {
			en := &n.Entries[i]
			if en.Linked {
				continue
			}
			if en.Attr.Type == TypeDir {
				children = append(children, en.Subtree)
			} else if en.Attr.Type == TypeReg {
				addContent(&en.Content)
			}
		}
	case KindRoot:
		r, err := DecodeRoot(b)
		if err != nil {
			return nil, nil, err
		}
		children = append(children, r.Tree)
		if !r.Links.Hash.IsZero() {
			children = append(children, r.Links)
		}
	case KindLinks:
		l, err := DecodeLinks(b)
		if err != nil {
			return nil, nil, err
		}
		for i := range l.Inodes {
			addContent(&l.Inodes[i].Content)
		}
	case KindManifest:
		m, err := DecodeManifest(b)
		if err != nil {
			return nil, nil, err
		}
		for _, x := range m.Extents {
			chunks = append(chunks, x.Chunk)
		}
	default:
		return nil, nil, ErrCorrupt
	}
	return children, chunks, nil
}
