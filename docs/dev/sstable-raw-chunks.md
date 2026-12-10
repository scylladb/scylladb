# Raw chunks in compressed SSTables

## Overview

The `min_compress_ratio` compression option (as in Cassandra, CASSANDRA-10520)
makes the writer store a `Data.db` chunk uncompressed ("raw") when compression
doesn't shrink it to less than `1 / min_compress_ratio` of its size. It targets
data that doesn't compress, such as encrypted or already-compressed values:
such chunks cost compressor CPU on every flush and compaction, and decompressor
CPU plus a buffer allocation on every read, for no space gain.

The option is `0` (off) or at least `1.0`, and requires a compressor. It applies
only to sstables written in the `mu` format; other formats ignore it.

## On-disk format

An sstable with raw chunks sets the `RawChunks` bit (bit 0) of the
`incompatible_features` entry of `Scylla.db`. In such an sstable, a chunk whose
stored length equals its uncompressed length is raw, and holds the data as-is.
A compressed chunk is always shorter than its uncompressed length: the writer
stores raw whatever doesn't shrink. A longer chunk is corruption.

Every chunk but the last has an uncompressed length of `chunk_length`; the last
one's follows from the uncompressed data length. So the rule needs no
threshold on disk, no per-chunk flag, and no padding. `CompressionInfo.db` is
unchanged, and doesn't hold the option.

Checksums and the digest cover the stored bytes exactly as for compressed
chunks, so checksum validation, file-based streaming and backup need no
changes.

## Compatibility

A version that reads `mu` but doesn't know `RawChunks` refuses the sstable
(unknown incompatible feature) rather than misreading raw chunks. Versions that
predate `mu` can't read `mu` at all.

`min_compress_ratio` is part of the table schema, which older versions refuse
to load (unknown compression option). So the option can be set only once every
node advertises the `MIN_COMPRESS_RATIO` cluster feature. Setting the option to
0 and rewriting the affected sstables (`upgradesstables -a`) removes raw chunks,
but doesn't allow a downgrade: once enabled, the cluster feature is persisted,
and a version that lacks it refuses to start.

## Writer: skipping hopeless compression

Trying to compress every chunk of incompressible data would keep most of the
CPU cost. The writer therefore tracks a streak of raw chunks
(`raw_chunk_heuristic` in `sstables/compress.hh`):

- After 2 consecutive chunks stored raw, following chunks are stored raw
  without trying.
- Every 4th chunk during such a streak is compressed anyway as a probe, so a
  switch to compressible data is noticed after at most 3 chunks stored raw,
  while a long incompressible run skips 3 of every 4 compression attempts.

A probe that compresses well enough ends the streak. The cost is compressible
data stored raw after an incompressible run. It matters only when incompressible
values span several chunks and alternate with compressible values of similar
size; tables where most data is incompressible, which are the ones that set
the option, lose well under 1%.

To bound that loss, the writer counts probes and those that compressed. Once
at least 10 probes were made and more than 1 in 10 compressed, it stops
skipping and compresses every chunk for the rest of the sstable. This is not a
hard bound: data whose layout repeats every 4 chunks, such as incompressible
and compressible values of 2 chunks each aligned to chunk boundaries, can put
every probe on an incompressible chunk.

## Reader

`mu` reads through `decompressing_cursor`, which skips the decompressor for a
raw chunk and copies its bytes out of the buffer read from disk. It doesn't
share that buffer, which can be much larger than a chunk.
