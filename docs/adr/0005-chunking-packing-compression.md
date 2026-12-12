# ADR 0005: Content-defined chunking, small-object packing, per-object compression

Status: accepted

## Decision
- File content is split with **FastCDC** (normalized gear hash). The default
  average chunk size is 1 MiB (min = avg/4, max = 4·avg). Fixed-size
  chunking is available per filesystem (`--chunker fixed:256K`), and is the
  natural choice for block images (experiment C).
- Files up to `InlineMax` (default 2 KiB) are stored inline in their
  directory entry.
- Objects under 256 KiB are written into **packs** of about 8 MiB. Every
  reference carries its location `(hash, size, stored size, pack, offset)`,
  so readers never consult an index. Readers fetch pack *segments* (1 MiB
  windows) with range requests, coalescing neighbouring small objects.
- Each object is compressed with zstd, and the compressed form is kept only
  if it saves at least 8%.
- Addresses are the SHA-256 of the *uncompressed* bytes. Integrity is
  verified on every read and every upload.
- Deduplication is **per tenant**. Object keys are prefixed
  `t/{tenant}/…`, and the dedup index is keyed by `(tenant, hash)`.
  Cross-tenant dedup is deliberately not done: it would let one tenant probe
  whether another holds a given file.

## Consequences
- Inserting bytes in the middle of a large file changes only about one or
  two chunks (measured in the chunking benchmark).
- Source trees made of thousands of small files become a few pack PUTs
  instead of thousands of object PUTs, and cold reads need few GETs.
- A partially dead pack is not compacted. GC deletes a pack only when none
  of its frames is reachable (production-readiness item).
