# Copyright 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for sstable validation.
#
# Namely, detecting discrepancies between index and data files.
# These tests produce pairs of sstables, that differ only slightly, mixes the
# index/data from the two of them, then runs `sstable validate` expecting it to
# find the discrepancies.
#############################################################################


import glob
import json
import os
import pytest
import random
import shutil
import struct
import subprocess
import tempfile


@pytest.fixture(scope="module")
def schema1_file():
    """Create a schema.cql for the schema1"""
    with tempfile.NamedTemporaryFile("w+t") as f:
        f.write("CREATE TABLE ks.tbl (pk int, ck int, v text, PRIMARY KEY (pk, ck))")
        f.flush()
        yield f.name


@pytest.fixture(scope="module")
def schema2_file():
    """Create a schema.cql for the schema2"""
    with tempfile.NamedTemporaryFile("w+t") as f:
        f.write("CREATE TABLE ks.tbl (pk int, ck int, v text, s text STATIC, PRIMARY KEY (pk, ck))")
        f.flush()
        yield f.name


@pytest.fixture(scope="module")
def large_rows():
    """Create a set of large rows"""
    rows = []
    v_1k = 'v' * 1024
    for ck in range(128):
        ck_raw = "0004{:08x}".format(ck)
        rows.append({ "type": "clustering-row", "key": { "raw": ck_raw }, "columns": { "v": { "is_live": True, "type": "regular", "timestamp": 1680263186359882, "value": v_1k } } })
    return rows


def find_component(generation, component_type, sst_dir):
    extension = "txt" if component_type == "TOC" else "db"
    comps = glob.glob(os.path.join(sst_dir, f"*-{str(generation)}-big-{component_type}.{extension}"))
    assert len(comps) == 1
    return comps[0]

def find_partition_index_component(generation, sst_dir):
    '''
    Returns Index.db or Partitions.db component path for an sstable,
    depending on the version.
    '''
    comps = (glob.glob(os.path.join(sst_dir, f"*-{str(generation)}-*-Index.db"))
             + glob.glob(os.path.join(sst_dir, f"*-{str(generation)}-*-Partitions.db")))
    assert len(comps) == 1
    return comps[0]

def rewrite_without_scylla(generation, sst_dir):
    toc = find_component(generation, "TOC", sst_dir)
    scylla = find_component(generation, "Scylla", sst_dir)
    os.remove(scylla)

    with open(toc, 'r') as f:
        new_toc = [line for line in f.read().splitlines(keepends=True) if line.strip() != "Scylla.db"]
    with open(toc, 'w') as f:
        f.write(''.join(new_toc))

@pytest.fixture(scope="module")
def sstable_cache(scylla_path):
    """Content-addressable sstable cache"""
    class cache:
        def __init__(self, scylla_path, workdir):
            self._scylla_path = scylla_path
            self._in_json = os.path.join(workdir, "input.json")
            self._store_dir = os.path.join(workdir, "sst_store_dir")
            self._cache = {}

            os.mkdir(self._store_dir)

        @property
        def dir(self):
            return self._store_dir

        def get_generation(self, sst, schema_file, version):
            json_str = json.dumps(sst)
            with open(schema_file, "r") as f:
                schema_content = f.read()
            cache_key = (json_str, schema_content, version)
            generation = self._cache.get(cache_key)
            if not generation is None:
                return generation
            with open(self._in_json, "w") as f:
                f.write(json_str)
            version_arg = ["--sstable-version", version] if version is not None else []
            generation = subprocess.check_output([self._scylla_path, "sstable", "write", *version_arg, "--schema-file", schema_file, "--output-dir", self._store_dir, "--input-file", self._in_json, "--input-format", "json"], text=True).strip()
            rewrite_without_scylla(generation, self._store_dir)
            self._cache[cache_key] = generation
            return generation

        def copy_sstable_to(self, generation, target_dir):
            for f in glob.glob(os.path.join(self._store_dir, f"*-{str(generation)}-big-*.*")):
                shutil.copy(f, target_dir)

    with tempfile.TemporaryDirectory() as workdir:
        yield cache(scylla_path, workdir)


def validate_mixed_sstable_pair(ssta, sstb, scylla_path, sst_cache, sst_work_dir, schema_file, version, error_message):
    """Validate an sstable, created by mixing the index and data from two different sstables.

    Check that the validation has the expected result (`error_message`).
    """
    generation_a = sst_cache.get_generation(ssta, schema_file, version)
    generation_b = sst_cache.get_generation(sstb, schema_file, version)
    shutil.rmtree(sst_work_dir)
    os.mkdir(sst_work_dir)
    sst_cache.copy_sstable_to(generation_a, sst_work_dir)
    shutil.copyfile(find_partition_index_component(generation_b, sst_cache.dir), find_partition_index_component(generation_a, sst_work_dir))

    res = subprocess.run([scylla_path, "sstable", "validate", "--schema-file", schema_file, find_component(generation_a, "Data", sst_work_dir)],
                         check=True,
                         stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE)
    out = res.stdout.decode('utf-8')
    err = res.stderr.decode('utf-8')
    sstables = json.loads(out)['sstables']
    valid = next(iter(sstables.values()))['valid']
    if error_message:
        assert not valid
        assert error_message in err
    else:
        print(err)
        assert valid


def make_partition(pk, ck, v):
    pks = [ "000400000001", "000400000000", "000400000002", "000400000003" ]
    r = { "type": "clustering-row", "key": { "raw": "0004{:08x}".format(ck) }, "columns": { "v": { "is_live": True, "type": "regular", "timestamp": 1680263186359882, "value": v } } }
    return { "key": { "raw": pks[pk] }, "clustering_elements": [ r ] }


def make_large_partition(pk, rows, with_static_row = False):
    pks = [ "000400000001", "000400000000", "000400000002", "000400000003" ]
    if with_static_row:
        return {
             "key": { "raw": pks[pk] },
             "static_row": { "s": { "is_live": True, "type": "regular", "timestamp": 1680263186359882, "value": "s" * 128 } },
             "clustering_elements": rows
             }
    else:
        return { "key": { "raw": pks[pk] }, "clustering_elements": rows }

big_versions = ["me"]
bti_versions = ["ms"]
versions = big_versions + bti_versions + [None]

@pytest.mark.parametrize("version", versions)
def test_scylla_sstable_validate_ok1(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, version):
    validate_mixed_sstable_pair(
            [make_partition(0, 0, 'v')],
            [make_partition(0, 0, 'v')],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "")

@pytest.mark.parametrize("version", versions)
def test_scylla_sstable_validate_ok2(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, version):
    validate_mixed_sstable_pair(
            [make_partition(0, 0, 'v'), make_partition(1, 0, 'v'), make_partition(2, 0, 'v')],
            [make_partition(0, 0, 'v'), make_partition(1, 0, 'v'), make_partition(2, 0, 'v')],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "")

@pytest.mark.parametrize("version", big_versions)
def test_scylla_sstable_validate_mismatching_partition(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, version):
    validate_mixed_sstable_pair(
            [make_partition(0, 0, 'v')],
            [make_partition(1, 0, 'v')],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: partition mismatch")

# FIXME: this should pass on ms too, no?
@pytest.mark.parametrize("version", big_versions)
def test_scylla_sstable_validate_mismatching_partition_large(cql, scylla_path, temp_workdir, schema1_file, large_rows, sstable_cache, version):
    validate_mixed_sstable_pair(
            [make_large_partition(0, large_rows)],
            [make_large_partition(1, large_rows)],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: partition mismatch")

@pytest.mark.parametrize("version", versions)
def test_scylla_sstable_validate_mismatching_position(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, version):
    validate_mixed_sstable_pair(
            [make_partition(0, 0, 'v'), make_partition(2, 0, 'v')],
            [make_partition(0, 0, 'vv'), make_partition(2, 0, 'v')],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: position mismatch")

@pytest.mark.parametrize("version", versions)
def test_scylla_sstable_validate_index_ends_before_data(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, version):
    validate_mixed_sstable_pair(
            [make_partition(0, 0, 'v'), make_partition(2, 0, 'v')],
            [make_partition(0, 0, 'v')],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: index is at EOF, but data file has more data")

@pytest.mark.parametrize("version", versions)
@pytest.mark.xfail(reason="index's EOF definition depends on data file size")
def test_scylla_sstable_validate_index_ends_before_data1(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, version):
    validate_mixed_sstable_pair(
            [make_partition(0, 0, 'v')],
            [make_partition(0, 0, 'vvvvvvvvvvvvvvvvvvvvvv'), make_partition(2, 0, 'v')],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: data is at EOF, but index has more data")

@pytest.mark.parametrize("version", versions)
@pytest.mark.xfail(reason="index's EOF definition depends on data file size")
def test_scylla_sstable_validate_index_ends_before_data2(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, version):
    validate_mixed_sstable_pair(
            [make_partition(0, 0, 'v')],
            [make_partition(0, 0, 'v'), make_partition(2, 0, 'v')],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: data is at EOF, but index has more data")

@pytest.mark.parametrize("version", versions)
def test_scylla_sstable_validate_large_rows_ok1(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, large_rows, version):
    validate_mixed_sstable_pair(
            [make_large_partition(0, large_rows)],
            [make_large_partition(0, large_rows)],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "")
    
@pytest.mark.parametrize("version", versions)
def test_scylla_sstable_validate_large_rows_ok2(cql, scylla_path, temp_workdir, schema2_file, sstable_cache, large_rows, version):
    validate_mixed_sstable_pair(
            [make_large_partition(0, large_rows)],
            [make_large_partition(0, large_rows)],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema2_file,
            version = version,
            error_message = "")

@pytest.mark.parametrize("version", versions)
def test_scylla_sstable_validate_large_rows_ok3(cql, scylla_path, temp_workdir, schema2_file, sstable_cache, large_rows, version):
    validate_mixed_sstable_pair(
            [make_large_partition(0, large_rows, True)],
            [make_large_partition(0, large_rows, True)],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema2_file,
            version = version,
            error_message = "")

@pytest.mark.parametrize("version", big_versions)
def test_scylla_sstable_validate_large_rows_mismatching_position1(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, large_rows, version):
    row_0x = { "type": "clustering-row", "key": { "raw": "000400000000" }, "columns": { "v": { "is_live": True, "type": "regular", "timestamp": 1680263186359882, "value": "v" } } }
    validate_mixed_sstable_pair(
            [make_large_partition(0, large_rows)],
            [make_large_partition(0, [row_0x] + large_rows[1:])],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: position mismatch: promoted index:")

@pytest.mark.parametrize("version", big_versions)
def test_scylla_sstable_validate_large_rows_mismatching_position2(cql, scylla_path, temp_workdir, schema2_file, sstable_cache, large_rows, version):
    validate_mixed_sstable_pair(
            [make_large_partition(0, large_rows, True)],
            [make_large_partition(0, large_rows)],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema2_file,
            version = version,
            error_message = "mismatching index/data: position mismatch: promoted index:")

@pytest.mark.parametrize("version", big_versions)
def test_scylla_sstable_validate_large_rows_mismatching_position3(cql, scylla_path, temp_workdir, schema2_file, sstable_cache, large_rows, version):
    validate_mixed_sstable_pair(
            [make_large_partition(0, large_rows)],
            [make_large_partition(0, large_rows, True)],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema2_file,
            version = version,
            error_message = "mismatching index/data: position mismatch: promoted index:")

@pytest.mark.parametrize("version", big_versions)
def test_scylla_sstable_validate_large_rows_mismatching_row(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, large_rows, version):
    validate_mixed_sstable_pair(
            [make_large_partition(0, [large_rows[1]] + large_rows[4:])],
            [make_large_partition(0, [large_rows[2]] + large_rows[4:])],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: clustering element")

@pytest.mark.parametrize("version", big_versions)
def test_scylla_sstable_validate_large_rows_end_of_pi_not_end_of_rows(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, large_rows, version):
    row_0x = { "type": "clustering-row", "key": { "raw": "000400000000" }, "columns": { "v": { "is_live": True, "type": "regular", "timestamp": 1680263186359882, "value": "v" } } }
    validate_mixed_sstable_pair(
            [make_large_partition(0, [row_0x]), make_partition(2, 0, 'v')],
            [make_large_partition(0, large_rows), make_partition(2, 0, 'v')],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: promoted index has more blocks, but it is end of partition")

@pytest.mark.parametrize("version", big_versions)
def test_scylla_sstable_validate_large_rows_end_of_rows_not_end_of_pi(cql, scylla_path, temp_workdir, schema1_file, sstable_cache, large_rows, version):
    validate_mixed_sstable_pair(
            [make_large_partition(0, large_rows), make_partition(2, 0, 'v')],
            [make_large_partition(0, large_rows[:96]), make_partition(2, 0, 'v')],
            scylla_path,
            sstable_cache,
            temp_workdir,
            schema_file = schema1_file,
            version = version,
            error_message = "mismatching index/data: promoted index has no more blocks, but partition")


@pytest.fixture
def compressed_sstable(scylla_path, temp_workdir):
    """Returns a function which writes an sstable of one partition with 270
    rows, in many compressed chunks, and optionally a second, smaller one. The
    function returns the schema file, the data file and the generation."""
    def write(version, second_partition=False):
        schema_file = os.path.join(temp_workdir, "schema.cql")
        with open(schema_file, "w") as f:
            f.write("CREATE TABLE ks.tbl (pk int, ck int, v text, PRIMARY KEY (pk, ck))"
                    " WITH compression = {'sstable_compression': 'LZ4Compressor', 'chunk_length_in_kb': 4}")
        # Random values, so that they don't compress to almost nothing
        rng = random.Random(0)
        rows = [make_partition(0, ck, rng.randbytes(500).hex())["clustering_elements"][0] for ck in range(270)]
        input_file = os.path.join(temp_workdir, "input.json")
        with open(input_file, "w") as f:
            json.dump([make_large_partition(0, rows)] + ([make_large_partition(1, rows[:30])] if second_partition else []), f)
        generation = subprocess.check_output([scylla_path, "sstable", "write", "--sstable-version", version, "--schema-file", schema_file,
                                              "--output-dir", temp_workdir, "--input-file", input_file, "--input-format", "json"], text=True).strip()
        return schema_file, find_component(generation, "Data", temp_workdir), generation
    return write

def run_sstable_tool(scylla_path, operation, schema_file, *args):
    return subprocess.run([scylla_path, "sstable", operation, "--schema-file", schema_file, *args], text=True, capture_output=True)

def query_rows(scylla_path, schema_file, data_file, temp_workdir):
    """Read the first row and one near the end, skipping the data between them"""
    query_file = os.path.join(temp_workdir, "query.cql")
    with open(query_file, "w") as f:
        f.write("SELECT ck FROM scylla_sstable.tbl WHERE pk = 1 AND ck IN (0, 268)")
    return run_sstable_tool(scylla_path, "query", schema_file, "--output-format", "json", "--query-file", query_file, data_file)

# The position of each compressed chunk of Data.db is stored in
# CompressionInfo.db. Check that if the positions don't increase, so a chunk
# would have a negative length, readers and the checksum validation report
# a malformed sstable, like for any other corruption.
# The "mu" format isn't tested, it doesn't read chunks by these positions.
# Reproduces SCYLLADB-6118.
@pytest.mark.parametrize("version", ["me", "ms", "mt"])
def test_compressed_chunk_positions_not_increasing(scylla_path, temp_workdir, compressed_sstable, version):
    schema_file, data_file, generation = compressed_sstable(version)
    # Scylla.db has a digest of CompressionInfo.db. Older versions didn't write it.
    rewrite_without_scylla(generation, temp_workdir)
    def validate_checksums():
        res = run_sstable_tool(scylla_path, "validate-checksums", schema_file, data_file)
        assert res.returncode == 0, res.stderr
        return next(iter(json.loads(res.stdout)["sstables"].values()))["valid"]
    assert validate_checksums()

    # The file ends with the array of 64-bit positions
    with open(find_component(generation, "CompressionInfo", temp_workdir), "r+b") as f:
        f.seek(-3 * 8, os.SEEK_END)
        a, b, _ = struct.unpack(">3Q", f.read())
        assert a < b
        f.seek(-3 * 8, os.SEEK_END)
        f.write(struct.pack(">3Q", a, b, a))

    assert not validate_checksums()
    res = run_sstable_tool(scylla_path, "dump-data", schema_file, data_file)
    assert res.returncode > 0
    assert "malformed_sstable_exception" in res.stderr

# Check that reading only some of the rows of a partition, from an sstable
# whose compressed Data.db is truncated, reports a malformed sstable.
# With a second partition, the read range ends before the last chunk. The file
# then ends inside the first buffer read, and the target of the skip is near the
# end of the range, so a check against the range alone isn't enough.
# Reproduces SCYLLADB-6118.
@pytest.mark.parametrize("second_partition", [False, True])
@pytest.mark.parametrize("version", ["me", "ms", "mt", "mu"])
def test_slice_of_truncated_compressed_data(scylla_path, temp_workdir, compressed_sstable, version, second_partition):
    schema_file, data_file, _ = compressed_sstable(version, second_partition)
    res = query_rows(scylla_path, schema_file, data_file, temp_workdir)
    assert res.returncode == 0, res.stderr
    assert json.loads(res.stdout) == [{"ck": 0}, {"ck": 268}]

    os.truncate(data_file, 10000 if second_partition else os.path.getsize(data_file) // 2)
    res = query_rows(scylla_path, schema_file, data_file, temp_workdir)
    assert res.returncode > 0, f"terminated by signal {-res.returncode}: {res.stderr}"
    assert "malformed_sstable_exception" in res.stderr
