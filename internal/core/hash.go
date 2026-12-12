// Package core defines the immutable, content-addressed data model shared by
// every layer of agentfs: hashes, chunk references, file extents, directory
// nodes and filesystem roots, together with their deterministic encoding.
package core

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// HashSize is the size in bytes of an object address.
const HashSize = 32

// Hash is the SHA-256 address of an immutable object's logical bytes.
type Hash [HashSize]byte

// ZeroHash is the "no object" sentinel.
var ZeroHash Hash

// Sum returns the address of logical bytes b.
func Sum(b []byte) Hash { return sha256.Sum256(b) }

func (h Hash) IsZero() bool                 { return h == ZeroHash }
func (h Hash) String() string               { return hex.EncodeToString(h[:]) }
func (h Hash) Short() string                { return hex.EncodeToString(h[:6]) }
func (h Hash) Bytes() []byte                { b := h; return b[:] }
func (h Hash) MarshalText() ([]byte, error) { return []byte(h.String()), nil }
func (h *Hash) UnmarshalText(b []byte) error {
	p, err := ParseHash(string(b))
	if err != nil {
		return err
	}
	*h = p
	return nil
}

// ParseHash parses a hex-encoded hash.
func ParseHash(s string) (Hash, error) {
	var h Hash
	if len(s) != HashSize*2 {
		return h, fmt.Errorf("invalid hash length %d", len(s))
	}
	if _, err := hex.Decode(h[:], []byte(s)); err != nil {
		return h, err
	}
	return h, nil
}

// HashFromBytes converts a 32-byte slice into a Hash.
func HashFromBytes(b []byte) (Hash, error) {
	var h Hash
	if len(b) == 0 {
		return h, nil
	}
	if len(b) != HashSize {
		return h, errors.New("invalid hash byte length")
	}
	copy(h[:], b)
	return h, nil
}

// ErrIntegrity is returned when stored bytes do not match their address.
var ErrIntegrity = errors.New("object integrity check failed")

// Verify checks that logical bytes b hash to h.
func Verify(h Hash, b []byte) error {
	if Sum(b) != h {
		return fmt.Errorf("%w: %s", ErrIntegrity, h.Short())
	}
	return nil
}
