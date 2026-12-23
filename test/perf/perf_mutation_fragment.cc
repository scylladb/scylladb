/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/testing/perf_tests.hh>

#include "test/lib/simple_schema.hh"
#include "test/perf/perf.hh"

#include "mutation/collection_mutation.hh"
#include "mutation/mutation_fragment.hh"
#include "types/map.hh"

namespace tests {

class clustering_row {
    mutable simple_schema _schema;
    perf::reader_concurrency_semaphore_wrapper _semaphore;
    reader_permit _permit;
    clustering_key _key;

    bytes _value_4;
    bytes _value_4k;
    bytes _value_1M;

    mutation_fragment _row_4;
    mutation_fragment _row_4k;
    mutation_fragment _row_1M;

public:
    clustering_row()
        : _semaphore(__FILE__)
        , _permit(_semaphore.make_permit())
        , _key(_schema.make_ckey(0))
        , _value_4(4, 'a')
        , _value_4k(4 * 1024, 'b')
        , _value_1M(1024 * 1024, 'c')
        , _row_4(_schema.make_row_from_serialized_value(_permit, _key, _value_4))
        , _row_4k(_schema.make_row_from_serialized_value(_permit, _key, _value_4k))
        , _row_1M(_schema.make_row_from_serialized_value(_permit, _key, _value_1M))
    { }

    schema_ptr schema() const { return _schema.schema(); }
    reader_permit permit() const { return _permit; }

    mutation_fragment& clustering_row_4() {
        return _row_4;
    }

    mutation_fragment& clustering_row_4k() {
        return _row_4k;
    }

    mutation_fragment& clustering_row_1M() {
        return _row_1M;
    }

    mutation_fragment make_clustering_row_4() const {
        return _schema.make_row_from_serialized_value(_permit, _key, _value_4);
    }

    mutation_fragment make_clustering_row_4k() const {
        return _schema.make_row_from_serialized_value(_permit, _key, _value_4k);
    }

    mutation_fragment make_clustering_row_1M() const {
        return _schema.make_row_from_serialized_value(_permit, _key, _value_1M);
    }
};

PERF_TEST_F(clustering_row, make_4)
{
    auto mf = make_clustering_row_4();
    perf_tests::do_not_optimize(mf);
}

PERF_TEST_F(clustering_row, make_4k)
{
    auto mf = make_clustering_row_4k();
    perf_tests::do_not_optimize(mf);
}

PERF_TEST_F(clustering_row, make_1M)
{
    auto mf = make_clustering_row_1M();
    perf_tests::do_not_optimize(mf);
}

PERF_TEST_F(clustering_row, copy_4)
{
    auto mf = mutation_fragment(*schema(), permit(), clustering_row_4());
    perf_tests::do_not_optimize(mf);
}

PERF_TEST_F(clustering_row, copy_4k)
{
    auto mf = mutation_fragment(*schema(), permit(), clustering_row_4k());
    perf_tests::do_not_optimize(mf);
}

PERF_TEST_F(clustering_row, copy_1M)
{
    auto mf = mutation_fragment(*schema(), permit(), clustering_row_1M());
    perf_tests::do_not_optimize(mf);
}

PERF_TEST_F(clustering_row, hash_4)
{
    clustering_row_4().mutate_as_clustering_row(*schema(), [&] (::clustering_row& cr) mutable {
        cr.cells().prepare_hash(*schema(), column_kind::regular_column);
        perf_tests::do_not_optimize(cr);
        cr.cells().clear_hash();
    });
}

PERF_TEST_F(clustering_row, hash_4k)
{
    clustering_row_4k().mutate_as_clustering_row(*schema(), [&] (::clustering_row& cr) mutable {
        cr.cells().prepare_hash(*schema(), column_kind::regular_column);
        perf_tests::do_not_optimize(cr);
        cr.cells().clear_hash();
    });
}

PERF_TEST_F(clustering_row, hash_1M)
{
    clustering_row_1M().mutate_as_clustering_row(*schema(), [&] (::clustering_row& cr) mutable {
        cr.cells().prepare_hash(*schema(), column_kind::regular_column);
        perf_tests::do_not_optimize(cr);
        cr.cells().clear_hash();
    });
}

// Merging map<int, blob> cells, with 20-byte values.
class collection_merge {
protected:
    data_type _type = map_type_impl::get_instance(int32_type, bytes_type, true);

    // Elements with keys first, first + step, ...
    static collection_mutation make(int32_t count, int32_t first, int32_t step, api::timestamp_type ts) {
        collection_mutation_writer w({});
        const auto value = bytes(20, 'v');
        for (int32_t i = 0; i < count; ++i) {
            const auto key = int32_type->decompose(first + i * step);
            w.push_back(managed_bytes_view(key), atomic_cell::make_live(*bytes_type, ts, value, atomic_cell::collection_member::yes));
        }
        return std::move(w).finish();
    }

    collection_mutation _one_of_5 = make(1, 5, 1, 2);
    collection_mutation _one_of_100 = make(1, 101, 1, 2);
    collection_mutation _one_of_10k = make(1, 10001, 1, 2);
    collection_mutation _even_5 = make(5, 0, 2, 1);
    collection_mutation _even_100 = make(100, 0, 2, 1);
    collection_mutation _odd_100 = make(100, 1, 2, 1);
    collection_mutation _even_10k = make(10000, 0, 2, 1);
};

PERF_TEST_F(collection_merge, one_into_one) { perf_tests::do_not_optimize(merge(*_type, _one_of_5, _one_of_100)); }
PERF_TEST_F(collection_merge, one_into_5) { perf_tests::do_not_optimize(merge(*_type, _even_5, _one_of_5)); }
PERF_TEST_F(collection_merge, one_into_100) { perf_tests::do_not_optimize(merge(*_type, _even_100, _one_of_100)); }
PERF_TEST_F(collection_merge, one_into_10k) { perf_tests::do_not_optimize(merge(*_type, _even_10k, _one_of_10k)); }
// No two consecutive elements come from the same side.
PERF_TEST_F(collection_merge, interleaved_100) { perf_tests::do_not_optimize(merge(*_type, _even_100, _odd_100)); }
PERF_TEST_F(collection_merge, same_5) { perf_tests::do_not_optimize(merge(*_type, _even_5, _even_5)); }
PERF_TEST_F(collection_merge, same_100) { perf_tests::do_not_optimize(merge(*_type, _even_100, _even_100)); }

}
