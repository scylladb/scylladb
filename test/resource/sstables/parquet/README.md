# Golden `mu_parquet` sstables

These sstables guard the reading of Parquet Data files that an older build
wrote. A change of the writer and the reader that passes every round trip
can still make files already on disk unreadable. These files catch that.

Change them only for an intended change of the format, and say so in the
commit message.

A `mu_parquet` sstable has the same file names as a `mu` sstable of the same
generation, except for its Data file. So the Parquet sstables are in this
tree of their own, and not next to the `mu` sstables.

## Copies of the resource sstables

Each directory other than `golden` mirrors a directory of
`test/resource/sstables` that has a `mu` sstable. It holds that sstable,
rewritten as `mu_parquet` with the default writer tunables, under the same
generation. The tests that read the resource sstables check them with their
hand-written assertions. `wrong_range_tombstone_order` has no copy, because
it is a compact storage table, which a Parquet sstable cannot store.

They were made with `scylla sstable upgrade`, which names its output with a
new UUID generation. For each `mu` sstable `<dir>/mu-<N>-big-Data.db`:

    scylla sstable upgrade --sstable-version mu_parquet --output-dir <tmp> <dir>/mu-<N>-big-Data.db

Then copy each file of `<tmp>` to the directory of the same path under
`test/resource/sstables/parquet`, with `mu-<uuid>-big-` replaced by
`mu-<N>-big-`.

## The `golden` set

`test_golden_sstables` in `test/boost/parquet_sstable_reader_test.cc` reads
these sstables and compares them with content that the test builds. Each
case covers a part of the format: a compression codec, many row groups with
late chunks, or a dictionary fallback. The test describes the cases.

To write them with the current writer:

    SCYLLA_TEST_PARQUET_GOLDEN_OUTPUT_DIR=<tmp> ./test.py --mode=dev test/boost/parquet_sstable_reader_test.cc::test_golden_sstables

The test writes the sstables to `<tmp>`, checks that each has the shape of
its case, and reads them back. Then replace `golden` with `<tmp>`.
