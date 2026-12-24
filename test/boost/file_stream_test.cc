/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "test/lib/cql_test_env.hh"
#include "test/lib/s3_fixture.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/eventually.hh"
#include "test/lib/exception_utils.hh"
#include "streaming/stream_blob.hh"
#include "message/messaging_service.hh"
#include "test/lib/error_injection.hh"
#include "test/lib/log.hh"
#include "test/lib/sstable_utils.hh"
#include "sstables/exceptions.hh"
#include "sstables/open_info.hh"
#include "sstables/sstables.hh"
#include "utils/overloaded_functor.hh"
#include "utils/UUID_gen.hh"
#include "schema/schema_builder.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/sstable_test_env.hh"
#include "test/lib/test_utils.hh"
#include "test/lib/gcs_fixture.hh"

#include <filesystem>
#include <ranges>
#include <set>
#include <fmt/ranges.h>
#include <boost/lexical_cast.hpp>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/test_fixture.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/future.hh>
#include <seastar/core/file.hh>
#include <seastar/core/fstream.hh>
#include <cstdio>
#include <sstream>
#include <unordered_set>
#include <cryptopp/sha.h>
#include "utils/io-wrappers.hh"
#include "db/config.hh"
#include "locator/abstract_replication_strategy.hh"
#include "locator/tablets.hh"

future<sstring> generate_file_hash(sstring filename) {
    auto f = co_await seastar::open_file_dma(filename, seastar::open_flags::ro);
    auto in = seastar::make_file_input_stream(std::move(f));
    CryptoPP::SHA256 hash;
    unsigned char digest[CryptoPP::SHA256::DIGESTSIZE];
    std::stringstream ss;
    while (true) {
        auto buf = co_await in.read();
        if (buf.empty()) {
            break;
        }
        hash.Update((const unsigned char*)buf.get(), buf.size());
    }
    co_await in.close();
    hash.Final(digest);
    for (int i = 0; i < CryptoPP::SHA256::DIGESTSIZE; i++) {
        ss << std::hex << std::setw(2) << std::setfill('0') << (int)digest[i];
    }
    co_return ss.str();
}

sstring generate_random_filename() {
    char filename[L_tmpnam];
    std::tmpnam(filename);
    return filename;
}

future<> write_random_content_to_file(const sstring& filename, size_t content_size = 1024) {
    auto f = co_await open_file_dma(filename, open_flags::rw | open_flags::create);
    auto ostream = co_await make_file_output_stream(std::move(f));
    srand(time(nullptr));
    for (size_t i = 0; i < content_size; ++i) {
        char c = rand() % 256;
        co_await ostream.write(&c, 1);
    }
    co_await ostream.close();
}

using namespace streaming;

// Build a cql_test_config whose db::config is set up for the given object-storage
// backend (S3 or GCS).  The caller is responsible for setting ms_listen when needed.
static cql_test_config make_object_storage_test_config(const data_dictionary::storage_options& so) {
    cql_test_config cfg;
    cfg.db_config = make_shared<db::config>();
    cfg.db_config->object_storage_endpoints(sstables::make_storage_options_config(so));
    cfg.keyspace_storage_options = so;
    return cfg;
}

// Build the CQL STORAGE = {...} map literal for a CREATE KEYSPACE statement.
static sstring make_storage_clause(const data_dictionary::storage_options& so) {
    auto m = so.to_map();
    return fmt::format("STORAGE = {{'type': '{}', 'endpoint': '{}', 'bucket': '{}'}}",
            so.type_string(), m.at("endpoint"), m.at("bucket"));
}

static future<bool>
do_test_file_stream(replica::database& db, netw::messaging_service& ms, std::vector<sstring> filelist, const sstring& suffix, bool inject_error, bool unsupported_file_ops = false) {
    bool ret = false;
    bool verb_register = false;
    auto ops_id = file_stream_id::create_random_id();
    auto& global_db = db.container();
    auto& global_ms = ms.container();
    int n_retries = 0;

    do {
        try {
            if (!verb_register) {
                co_await smp::invoke_on_all([&] {
                    return global_ms.local().register_stream_blob([&](const rpc::client_info& cinfo, streaming::stream_blob_meta meta, rpc::source<streaming::stream_blob_cmd_data> source) {
                        const auto& from = cinfo.retrieve_auxiliary<locator::host_id>("host_id");
                        auto sink = global_ms.local().make_sink_for_stream_blob(source);
                        (void)stream_blob_handler(global_db.local(), global_ms.local(), from, meta, sink, source, [&suffix](auto&, const streaming::stream_blob_meta& meta, streaming::keep_outside_table) -> future<output_result> {
                            auto path = meta.filename + suffix;
                            auto f = co_await open_file_dma(path, open_flags::wo|open_flags::create);
                            auto out = co_await make_file_output_stream(std::move(f));
                            co_return output_result{
                                [path = std::move(path)](store_result res) -> future<> {
                                    if (res != store_result::ok) {
                                        co_await remove_file(path);
                                    }
                                },
                                std::move(out)
                            };
                        }, inject_error).handle_exception([sink, source, ms = global_ms.local().shared_from_this()] (std::exception_ptr eptr) {
                            testlog.warn("Failed to run stream blob handler: {}", eptr);
                        });
                        return make_ready_future<rpc::sink<streaming::stream_blob_cmd_data>>(sink);
                    });
                });
            }
            verb_register = true;
            auto table = table_id::create_random_id();
            auto files = std::list<stream_blob_info>();
            auto hostid = db.get_token_metadata().get_my_id();
            seastar::shard_id dst_shard_id = 0;
            co_await mark_tablet_stream_start(ops_id);
            auto targets = std::vector<node_and_shard>{node_and_shard{hostid, dst_shard_id}};
            for (const auto& filename : filelist) {
                auto fops = file_ops::stream_sstables;
                fops = unsupported_file_ops ? file_ops(0xff55) : fops;
                auto file = co_await open_file_dma(filename, open_flags::ro);
                auto& info = files.emplace_back();
                info.filename = filename;
                info.fops = fops;
                info.source = [file = std::move(file)](const file_input_stream_options& foptions) mutable -> future<input_stream<char>> {
                    co_return make_file_input_stream(std::move(file), foptions);
                };
            }
            size_t stream_bytes = co_await tablet_stream_files(ms, std::move(files), targets, table, ops_id, service::null_topology_guard, stream_reason::tablet_migration, inject_error);
            co_await mark_tablet_stream_done(ops_id);
            testlog.info("do_test_file_stream[{}] status=ok files={} stream_bytes={}", ops_id, filelist.size(), stream_bytes);
            ret = true;
        } catch (seastar::rpc::stream_closed&) {
            testlog.warn("do_test_file_stream[{}] status=fail error={} retry={}", ops_id, std::current_exception(), n_retries++);
            if (n_retries < 3) {
                testlog.info("Retrying send");
                continue;
            }
        } catch (...) {
            testlog.warn("do_test_file_stream[{}] status=fail error={}", ops_id, std::current_exception());
        }
    } while (false);

    if (verb_register) {
        co_await smp::invoke_on_all([&global_ms] {
            return global_ms.local().unregister_stream_blob();
        });
    }
    co_return ret;
}

static future<> corrupt_digest_component(sstables::shared_sstable sst) {
    auto f = co_await open_file_dma(sstables::test(sst).filename(component_type::Digest).native(), open_flags::rw);
    auto stream = make_file_input_stream(f);
    auto digest_str = co_await util::read_entire_stream_contiguous(stream);
    auto digest = boost::lexical_cast<uint32_t>(digest_str);
    auto new_digest = to_sstring<bytes>(digest + 1); // make it invalid
    co_await f.dma_write(0, new_digest.c_str(), new_digest.size());
    co_await stream.close();
}

static future<> corrupt_data_component(sstables::shared_sstable sst) {
    auto f = co_await open_file_dma(sstables::test(sst).filename(component_type::Data).native(), open_flags::wo);
    const auto align = f.memory_dma_alignment();
    const auto len = f.disk_write_dma_alignment();
    auto wbuf = seastar::temporary_buffer<char>::aligned(align, len);
    std::fill(wbuf.get_write(), wbuf.get_write() + len, 0xba);
    co_await f.dma_write(0, wbuf.get(), len);
    co_await f.close();
}

static std::function<future<>(shared_sstable)> corrupt_component_fn(component_type component) {
    return [component](shared_sstable sst) {
        return seastar::async([sst, component] {
            slightly_corrupt_sstable(sst, component);
        });
    };
}

// The component holding the sstable's index. Formats with a summary keep it in
// Index.db, the trie-index formats (ms, mt) keep it in Partitions.db.
static component_type index_component_of(const shared_sstable& sst) {
    return sstables::has_summary_and_index(sst->get_version()) ? component_type::Index : component_type::Partitions;
}

static std::function<future<>(shared_sstable)> corrupt_index_component_fn() {
    return [](shared_sstable sst) {
        return seastar::async([sst] {
            slightly_corrupt_sstable(sst, index_component_of(sst));
        });
    };
}

using compress_sstable = bool_class<struct compress_sstable_tag>;
static future<>
do_test_sstable_stream(cql_test_env& env, compress_sstable compress, std::function<future<>(shared_sstable)> corruption_fn = nullptr, const sstring& expected_error_msg = "", sstring storage_clause = "") {
    sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
    bool verb_register = false;
    auto ops_id = file_stream_id::create_random_id();
    auto& db = env.local_db();
    auto& ms = env.get_messaging_service().local();
    auto& global_db = db.container();
    auto& global_ms = ms.container();
    int n_retries = 0;
    bool exception_caught = false;
    do {
        try {
            if (!verb_register) {
                co_await smp::invoke_on_all([&global_db, &global_ms] {
                    return global_ms.local().register_stream_blob([&global_db, &global_ms](const rpc::client_info& cinfo, streaming::stream_blob_meta meta, rpc::source<streaming::stream_blob_cmd_data> source) {
                        const auto& from = cinfo.retrieve_auxiliary<locator::host_id>("host_id");
                        auto sink = global_ms.local().make_sink_for_stream_blob(source);
                        (void)stream_blob_handler(global_db.local(), global_ms.local(), from, meta, sink, source, [](auto&, const streaming::stream_blob_meta& meta, streaming::keep_outside_table) -> future<output_result> {
                            auto path = meta.filename;
                            auto f = co_await open_file_dma(path, open_flags::wo|open_flags::create);
                            auto out = co_await make_file_output_stream(std::move(f));
                            co_return output_result {
                                [path = std::move(path)](store_result res) -> future<> {
                                    co_await remove_file(path);
                                },
                                std::move(out)
                            };
                        }, false).handle_exception([sink, source, ms = global_ms.local().shared_from_this()] (std::exception_ptr eptr) {
                            testlog.warn("Failed to run stream blob handler: {}", eptr);
                        });
                        return make_ready_future<rpc::sink<streaming::stream_blob_cmd_data>>(sink);
                    });
                });
            }
            verb_register = true;

            sstring ks_stmt = "CREATE KEYSPACE ks_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}";
            if (!storage_clause.empty()) {
                ks_stmt += " AND " + storage_clause;
            }
            co_await env.execute_cql(ks_stmt + ";");
            if (compress) {
                co_await env.execute_cql("CREATE TABLE ks_test.cf (pk text PRIMARY KEY, v int);");
            } else {
                co_await env.execute_cql("CREATE TABLE ks_test.cf (pk text PRIMARY KEY, v int) WITH compression = { 'sstable_compression' : '' };");
            }

            for (int i = 0; i < 10; i++) {
                co_await env.execute_cql(format("INSERT INTO ks_test.cf (pk, v) VALUES ('key_{}', {});", i, i * 10));
            }

            auto& table = db.find_column_family("ks_test", "cf");
            co_await table.flush();
            auto schema = table.schema();

            auto range = dht::token_range::make_open_ended_both_sides();
            auto sstables = co_await table.take_storage_snapshot(range);

            BOOST_REQUIRE_GT(sstables.size(), 0);

            auto table_id = schema->id();
            auto files = std::list<stream_blob_info>();
            auto hostid = db.get_token_metadata().get_my_id();
            seastar::shard_id dst_shard_id = 0;

            co_await mark_tablet_stream_start(ops_id);
            auto targets = std::vector<node_and_shard>{node_and_shard{hostid, dst_shard_id}};
            auto permit = co_await db.obtain_reader_permit(table, "test_stream", db::no_timeout, {});

            auto sst_snapshot = sstables.front();
            if (corruption_fn) {
                co_await corruption_fn(sst_snapshot.sst);
            }
            auto sources = co_await sstables::create_stream_sources(sst_snapshot, permit);

            for (auto& source : sources) {
                auto& info = files.emplace_back();
                info.filename = source->component_basename();
                info.fops = file_ops::stream_sstables;
                info.source = [source = std::move(source)](const file_input_stream_options& foptions) mutable -> future<input_stream<char>> {
                    co_return co_await source->input(foptions);
                };
            }

            size_t stream_bytes = co_await tablet_stream_files(ms, std::move(files), targets, table_id, ops_id, service::null_topology_guard, stream_reason::tablet_migration, false);
            co_await mark_tablet_stream_done(ops_id);
            testlog.info("do_test_sstable_stream[{}] status=ok stream_bytes={}", ops_id, stream_bytes);
        } catch (seastar::rpc::stream_closed&) {
            testlog.warn("do_test_sstable_stream[{}] status=fail error={} retry={}", ops_id, std::current_exception(), n_retries++);
            if (n_retries < 3) {
                testlog.info("Retrying send");
                continue;
            }
        } catch (const malformed_sstable_exception& e) {
            testlog.warn("do_test_sstable_stream[{}] status=fail error={}", ops_id, std::current_exception());
            exception_caught = (sstring(e.what()).find(expected_error_msg) != sstring::npos);
        }
    } while (false);

    if (corruption_fn) {
        BOOST_REQUIRE(exception_caught);
    } else {
        BOOST_REQUIRE(!exception_caught);
    }

    if (verb_register) {
        co_await smp::invoke_on_all([&global_ms] {
            return global_ms.local().unregister_stream_blob();
        });
    }
}

void do_test_file_stream(bool inject_error) {
    cql_test_config cfg;
    cfg.ms_listen = true;
    std::vector<sstring> files;
    std::vector<sstring> files_rx;
    std::vector<sstring> hash_tx;
    std::vector<sstring> hash_rx;
    size_t nr_files = 10;
    size_t file_size = 0;
    static const sstring suffix = ".rx";

    while (files.size() != nr_files) {
        auto name = generate_random_filename();
        files.push_back(name);
        files_rx.push_back(name + suffix);
    }

    size_t base_size = 1024;

#ifdef SEASTAR_DEBUG
    base_size = 1;
#endif

    for (auto& file : files) {
        if (file_size == 0) {
            file_size = 1 * 1024 * base_size;
        } else {
            file_size = (rand() % 10) * 1024 * base_size + rand() % base_size;
        }
        file_size = std::max(size_t(1), file_size);
        testlog.info("file_tx={} file_size={}", file, file_size);
        write_random_content_to_file(file, file_size).get();
    }

    do_with_cql_env_thread([files, inject_error] (auto& e) {
        do_test_file_stream(e.local_db(), e.get_messaging_service().local(), files, suffix, inject_error).get();
    }, cfg).get();

    bool cleanup = true;
    for (auto& file : files) {
        auto hash = generate_file_hash(file).get();
        testlog.info("file_tx={}    hash={}", file, hash);
        hash_tx.push_back(hash);
        if (cleanup) {
            seastar::remove_file(file).get();
        }
    }
    for (auto& file : files_rx) {
        sstring hash = "SKIP";
        try {
            hash = generate_file_hash(file).get();
            if (cleanup) {
                seastar::remove_file(file).get();
            }
        } catch (...) {
            if (!inject_error) {
                throw;
            }
        }
        hash_rx.push_back(hash);
        testlog.info("file_rx={} hash={}", file, hash);
    }

    BOOST_REQUIRE(hash_tx.size() == hash_rx.size());
    for (size_t i = 0; i < hash_tx.size(); i++) {
        testlog.info("Check tx_hash={} rx_hash={}", hash_tx[i], hash_rx[i]);
        if (inject_error) {
            BOOST_REQUIRE(hash_tx[i] == hash_rx[i] || sstring("SKIP") == hash_rx[i]);
        } else {
            BOOST_REQUIRE(hash_tx[i] == hash_rx[i]);
        }
    }
}

void do_test_unsupported_file_ops() {
    bool inject_error = false;
    bool unsupported_file_ops = true;

    cql_test_config cfg;
    cfg.ms_listen = true;
    std::vector<sstring> files;
    size_t nr_files = 2;
    size_t file_size = 1024;

    while (files.size() != nr_files) {
        auto name = generate_random_filename();
        files.push_back(name);
    }

    for (auto& file : files) {
        testlog.info("file_tx={} file_size={}", file, file_size);
        write_random_content_to_file(file, file_size).get();
    }

    do_with_cql_env_thread([files, inject_error, unsupported_file_ops] (auto& e) {
        auto ok = do_test_file_stream(e.local_db(), e.get_messaging_service().local(), files, "", inject_error, unsupported_file_ops).get();
        // Stream with a unsupported file ops should fail
        BOOST_REQUIRE(ok == false);
    }, cfg).get();

    for (auto& file : files) {
        seastar::remove_file(file).get();
    }
}

SEASTAR_THREAD_TEST_CASE(test_file_stream) {
    bool inject_error = false;
    auto outgoing_before = get_tablet_streaming_total_outgoing_bytes(stream_reason::tablet_migration);
    auto incoming_before = get_tablet_streaming_total_incoming_bytes(stream_reason::tablet_migration);
    do_test_file_stream(inject_error);
    auto outgoing = get_tablet_streaming_total_outgoing_bytes(stream_reason::tablet_migration) - outgoing_before;
    auto incoming = get_tablet_streaming_total_incoming_bytes(stream_reason::tablet_migration) - incoming_before;
    BOOST_REQUIRE_GT(outgoing, 0);
    BOOST_REQUIRE_EQUAL(outgoing, incoming);
}

SEASTAR_THREAD_TEST_CASE(test_file_stream_inject_error) {
    bool inject_error = true;
    do_test_file_stream(inject_error);
}

SEASTAR_THREAD_TEST_CASE(test_unsupported_file_ops) {
    do_test_unsupported_file_ops();
}

SEASTAR_THREAD_TEST_CASE(test_sink_wrapper) {
    std::vector<temporary_buffer<char>> bufs;

    auto sink = create_memory_sink(bufs);
    auto file = create_file_for_sink(std::move(sink));

    auto wa = file.disk_write_dma_alignment();

    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<unsigned> dist(0u, 255u);

    constexpr auto n_bufs = 11;

    std::vector<temporary_buffer<char>> src;
    src.reserve(n_bufs);
    for (int i = 0; i < n_bufs; ++i) {
        temporary_buffer<char> buf(wa);
        std::generate(buf.get_write(), buf.get_write() + wa, [&] {
            return (char)dist(gen);
        });
        src.emplace_back(std::move(buf));
    }

    uint64_t pos = 0;
    for (auto& buf : src) {
        pos += file.dma_write(pos, buf.get(), buf.size()).get();
    }

    auto final_len = n_bufs * wa - wa/3;
    file.truncate(final_len).get();
    file.flush().get();
    file.close().get();

    auto res = std::accumulate(bufs.begin(), bufs.end(), size_t(0), [](size_t s, auto& buf) {
        return s + buf.size();
    });

    BOOST_REQUIRE_EQUAL(final_len, res);

    temporary_buffer<char> lin1(wa*n_bufs), lin2(wa*n_bufs);

    std::accumulate(src.begin(), src.end(), lin1.get_write(), [](char* dst, temporary_buffer<char>& buf) {
        return std::copy(buf.begin(), buf.end(), dst);
    });
    std::accumulate(bufs.begin(), bufs.end(), lin2.get_write(), [](char* dst, temporary_buffer<char>& buf) {
        return std::copy(buf.begin(), buf.end(), dst);
    });

    BOOST_REQUIRE(std::equal(lin1.begin(), lin1.begin() + final_len, lin2.begin()));
}

SEASTAR_THREAD_TEST_CASE(test_sink_wrapper_iovec) {
    std::vector<temporary_buffer<char>> bufs;

    auto sink = create_memory_sink(bufs);
    auto file = create_file_for_sink(std::move(sink));

    auto wa = file.disk_write_dma_alignment();

    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<unsigned> dist(0u, 255u);

    constexpr auto n_bufs = 11;
    temporary_buffer<char> src(wa * n_bufs);

    std::generate(src.get_write(), src.get_write() + src.size(), [&] {
        return (char)dist(gen);
    });

    std::uniform_int_distribution<size_t> sdist(1u, wa);

    auto* p = src.get_write();
    uint64_t pos = 0, end = src.size();

    while (pos < end) {
        std::vector<iovec> iovs;
        auto rem = size_t(end - pos);
        auto p2 = p + pos;
        while (iovs.size() < 5 && rem != 0) {
            auto size = std::min(sdist(gen), rem);
            iovs.emplace_back(iovec{p2, size});
            p2 += size;
            rem -= size;
        }

        auto written = file.dma_write(pos, std::move(iovs)).get();
        pos += written;
    }

    auto final_len = src.size() - wa/3;
    file.truncate(final_len).get();
    file.flush().get();
    file.close().get();

    auto res = std::accumulate(bufs.begin(), bufs.end(), size_t(0), [](size_t s, auto& buf) {
        return s + buf.size();
    });

    BOOST_REQUIRE_EQUAL(final_len, res);

    temporary_buffer<char> lin(wa*n_bufs);

    std::accumulate(bufs.begin(), bufs.end(), lin.get_write(), [](char* dst, temporary_buffer<char>& buf) {
        return std::copy(buf.begin(), buf.end(), dst);
    });

    BOOST_REQUIRE(std::equal(lin.begin(), lin.begin() + final_len, src.begin()));
}

static void test_sstable_stream(compress_sstable compress, std::function<future<>(shared_sstable)> corruption_fn = nullptr, const sstring& expected_error_msg = "",
    cql_test_config cfg = {}, sstring storage_clause = "") {
    cfg.ms_listen = true;
    do_with_cql_env_thread([&](cql_test_env& env) {
        do_test_sstable_stream(env, compress, corruption_fn, expected_error_msg, storage_clause).get();
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_compressed) {
    test_sstable_stream(compress_sstable::yes);
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_uncompressed) {
    test_sstable_stream(compress_sstable::no);
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_checksum_mismatched_compressed) {
    test_sstable_stream(compress_sstable::yes, corrupt_data_component, "failed checksum");
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_checksum_mismatched_uncompressed) {
    test_sstable_stream(compress_sstable::no, corrupt_data_component, "failed checksum");
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_digest_mismatched_compressed) {
    test_sstable_stream(compress_sstable::yes, corrupt_digest_component, "Digest mismatch");
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_digest_mismatched_uncompressed) {
    test_sstable_stream(compress_sstable::no, corrupt_digest_component, "Digest mismatch");
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_index_digest_mismatched) {
    test_sstable_stream(compress_sstable::no, corrupt_index_component_fn(), "digest mismatch");
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_scylla_digest_mismatched) {
    test_sstable_stream(compress_sstable::no, corrupt_component_fn(component_type::Scylla), "digest mismatch");
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_toc_digest_mismatched) {
    test_sstable_stream(compress_sstable::no, corrupt_component_fn(component_type::TOC), "digest mismatch");
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_statistics_digest_mismatched) {
    test_sstable_stream(compress_sstable::no, corrupt_component_fn(component_type::Statistics), "digest mismatch");
}

// Exercises the sstable_stream_sink_impl::output() path with local and object storage.
// Before the fix, output() used open_file() which for S3 returns a readable_file
// (read-only). Writing through it threw std::logic_error("unsupported operation
// on s3 readable file"), breaking tablet migration streaming entirely.
static future<> test_stream_sink_write(sstables::test_env_config cfg) {
    return sstables::test_env::do_with_async([](sstables::test_env& env) {
        using namespace sstables;

        auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .build();

        auto generation = env.new_generation();
        auto& mgr = env.manager();
        auto s_opts = env.get_storage_options();
        auto desc = sstables::entry_descriptor(generation, sstable_id(generation.as_uuid()),
                get_highest_sstable_version(), sstable::format_types::big, component_type::TOC);

        std::visit(overloaded_functor {
            [&env] (data_dictionary::storage_options::local& o) { o.dir = env.tempdir().path().native(); },
            [] (data_dictionary::storage_options::object_storage& o) { o.location = std::nullopt; },
        }, s_opts.value);

        auto sink = create_stream_sink(s, mgr, mgr.attach_table_storage(*s, s_opts), sstable_state::normal, desc, {});

        // output() would succeed before the fix (wrapping the read-only file into a stream),
        // but the write below would throw std::logic_error("unsupported operation on s3 readable file").
        auto out = sink->output(file_open_options{}, file_output_stream_options{}).get();

        auto data = tests::random::get_bytes(4096);
        out.write(reinterpret_cast<const char*>(data.data()), data.size()).get();
        out.flush().get();
        out.close().get();
    }, std::move(cfg));
}

SEASTAR_TEST_CASE(test_stream_sink_write_local) {
    return test_stream_sink_write(sstables::test_env_config{});
}

SEASTAR_TEST_CASE(test_stream_sink_write_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_stream_sink_write(sstables::test_env_config{ .storage = make_test_object_storage_options("S3") });
}

SEASTAR_FIXTURE_TEST_CASE(test_stream_sink_write_gs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_stream_sink_write(sstables::test_env_config{ .storage = make_test_object_storage_options("GS") });
}

SEASTAR_THREAD_TEST_CASE(test_stream_sink_stamps_scrub_time_on_completion) {
    do_with_cql_env_thread([] (cql_test_env& env) {
        using namespace sstables;

        auto& db = env.local_db();
        env.execute_cql("CREATE KEYSPACE ks_scrub_time WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};").get();
        env.execute_cql("CREATE TABLE ks_scrub_time.cf (pk text PRIMARY KEY, v int);").get();
        for (int i = 0; i < 10; i++) {
            env.execute_cql(format("INSERT INTO ks_scrub_time.cf (pk, v) VALUES ('key_{}', {});", i, i * 10)).get();
        }

        auto& table = db.find_column_family("ks_scrub_time", "cf");
        table.flush().get();
        auto schema = table.schema();

        auto snapshots = table.take_storage_snapshot(dht::token_range::make_open_ended_both_sides()).get();
        BOOST_REQUIRE_GT(snapshots.size(), 0);
        auto& snapshot = snapshots.front();

        auto permit = db.obtain_reader_permit(table, "test_scrub_time", db::no_timeout, {}).get();
        auto sources = create_stream_sources(snapshot, permit).get();
        BOOST_REQUIRE_GT(sources.size(), 0);

        auto gen = table.get_sstable_generation_generator()();
        constexpr auto foptions = file_open_options{};
        constexpr auto soptions = file_output_stream_options{};
        const auto fis_options = file_input_stream_options{};

        std::optional<db_clock::time_point> scylla_component_received;
        shared_sstable received;

        for (size_t i = 0; i < sources.size(); i++) {
            auto& source = sources[i];
            auto descriptor = snapshot.sst->get_descriptor(source->type());
            descriptor.generation = gen;

            auto sink = create_stream_sink(schema, table.get_sstables_manager(), table.get_table_storage(),
                    sstable_state::normal, descriptor,
                    sstable_stream_sink_cfg{.last_component = i + 1 == sources.size(), .update_scrub_time = true});

            auto out = sink->output(foptions, soptions).get();
            auto in = source->input(fis_options).get();
            seastar::copy(in, out).get();
            in.close().get();
            out.close().get();

            if (source->type() == component_type::Scylla) {
                scylla_component_received = db_clock::now();
                // db_clock has millisecond resolution, move past this tick.
                seastar::sleep(std::chrono::milliseconds(10)).get();
            }

            sink->validate_integrity().get();
            if (auto sst = sink->close().get()) {
                received = std::move(sst);
            }
        }

        BOOST_REQUIRE(scylla_component_received);
        BOOST_REQUIRE(received);

        // Check what was persisted rather than what the sink left in memory.
        auto reopened = table.get_sstables_manager().make_sstable(schema, table.get_table_storage(),
                received->generation(), *received->sstable_identifier(), sstable_state::normal,
                received->get_version(), received->get_format());
        reopened->load_metadata().get();

        auto scrub_time = reopened->get_scrub_time();
        BOOST_REQUIRE(scrub_time);
        BOOST_REQUIRE_GT(*scrub_time, *scylla_component_received);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_storage_sstables_snapshot) {
    do_with_cql_env_thread([] (cql_test_env& env) {
        auto& db = env.local_db();
        env.execute_cql("CREATE KEYSPACE ks_snap WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};").get();
        env.execute_cql("CREATE TABLE ks_snap.cf (pk text PRIMARY KEY, v int);").get();
        for (int i = 0; i < 10; i++) {
            env.execute_cql(format("INSERT INTO ks_snap.cf (pk, v) VALUES ('key_{}', {});", i, i * 10)).get();
        }

        auto& table = db.find_column_family("ks_snap", "cf");
        table.flush().get();

        auto with_files = table.take_storage_snapshot(dht::token_range::make_open_ended_both_sides()).get();
        BOOST_REQUIRE_GT(with_files.size(), 0);
        std::unordered_set<sstables::shared_sstable> expected;
        for (auto& snap : with_files) {
            BOOST_REQUIRE(!snap.files.empty());
            expected.insert(snap.sst);
        }

        auto ssts = table.take_storage_sstables_snapshot(dht::token_range::make_open_ended_both_sides()).get();
        BOOST_REQUIRE_EQUAL(ssts.size(), expected.size());
        for (auto& sst : ssts) {
            BOOST_REQUIRE(expected.contains(sst));
        }
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_storage_snapshot_callback) {
    cql_test_config cfg;
    cfg.db_config->experimental_features({db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES},
            db::config::config_source::CommandLine);
    do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("CREATE KEYSPACE ks_snap_cb WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'initial': 1} AND consistency = 'global';").get();
        env.execute_cql("CREATE TABLE ks_snap_cb.cf (pk text PRIMARY KEY, v int);").get();
        for (int i = 0; i < 10; i++) {
            env.execute_cql(format("INSERT INTO ks_snap_cb.cf (pk, v) VALUES ('key_{}', {});", i, i * 10),
                    std::make_unique<cql3::query_options>(db::consistency_level::QUORUM, std::vector<cql3::raw_value>{})).get();
        }
        // A write returns once its raft entry is committed, which may be before it is applied.
        // A QUORUM read does a read barrier, which waits for that.
        env.execute_cql("SELECT v FROM ks_snap_cb.cf WHERE pk = 'key_0';",
                std::make_unique<cql3::query_options>(db::consistency_level::QUORUM, std::vector<cql3::raw_value>{})).get();
        const auto table_id = env.local_db().find_schema("ks_snap_cb", "cf")->id();
        const auto& tmap = env.local_db().get_token_metadata().tablets().get_tablet_map(table_id);
        const auto shard = tmap.get_tablet_info(tmap.first_tablet()).replicas[0].shard;
        const auto gid = tmap.get_tablet_raft_info(tmap.first_tablet()).group_id;

        env.db().invoke_on(shard, [table_id, gid] (replica::database& db) -> future<> {
            auto& table = db.find_column_family(table_id);
            // The data is still in a memtable: the callback comes after the flush, when the
            // sstable is already in the list.
            size_t calls = 0;
            size_t sstables_at_callback = 0;
            const auto snapshot = co_await table.take_storage_snapshot(gid, [&] {
                ++calls;
                sstables_at_callback = table.get_sstables()->size();
            });
            BOOST_REQUIRE_EQUAL(calls, 1);
            BOOST_REQUIRE_GT(snapshot.size(), 0);
            BOOST_REQUIRE_EQUAL(sstables_at_callback, snapshot.size());

            BOOST_REQUIRE_EXCEPTION(co_await table.take_storage_snapshot(gid, [] {
                throw std::runtime_error("refused");
            }), std::runtime_error, exception_predicate::message_equals("refused"));
            // A group which the table doesn't know.
            BOOST_REQUIRE_EXCEPTION(co_await table.take_storage_snapshot(raft::group_id(utils::UUID_gen::get_time_UUID()), [] {}),
                    std::runtime_error, exception_predicate::message_contains("this shard holds no data of it"));
        }).get();
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_stream_files_picked_by_caller) {
    do_with_cql_env_thread([] (cql_test_env& env) {
        auto& db = env.local_db();
        env.execute_cql("CREATE KEYSPACE ks_snap_pick WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'initial': 1};").get();
        env.execute_cql("CREATE TABLE ks_snap_pick.cf (pk text PRIMARY KEY, v int);").get();
        for (int i = 0; i < 10; i++) {
            env.execute_cql(format("INSERT INTO ks_snap_pick.cf (pk, v) VALUES ('key_{}', {});", i, i * 10)).get();
        }
        auto& table = db.find_column_family("ks_snap_pick", "cf");
        table.flush().get();
        const auto schema = table.schema();

        streaming::stream_files_request req;
        req.ops_id = streaming::file_stream_id::create_random_id();
        req.keyspace_name = schema->ks_name();
        req.table_name = schema->cf_name();
        req.table = schema->id();
        req.range = dht::token_range::make_open_ended_both_sides();
        req.targets = {streaming::node_and_shard{db.get_token_metadata().get_my_id(), 0}};
        req.topo_guard = service::null_topology_guard;

        // The caller picks nothing, so none of the table's sstables is sent.
        bool asked = false;
        const auto resp = streaming::tablet_stream_files_handler(db, env.get_messaging_service().local(), req,
                [&] (replica::table& t) -> future<utils::chunked_vector<sstables::sstable_files_snapshot>> {
            BOOST_REQUIRE(&t == &table);
            asked = true;
            co_return utils::chunked_vector<sstables::sstable_files_snapshot>();
        }).get();
        BOOST_REQUIRE(asked);
        BOOST_REQUIRE_EQUAL(resp.stream_bytes, 0);
    }).get();
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_kept_outside_table) {
    cql_test_config cfg;
    cfg.ms_listen = true;
    do_with_cql_env_thread([] (cql_test_env& env) {
        auto& db = env.local_db();
        auto& ms = env.get_messaging_service().local();
        auto& vbw = env.view_building_worker();
        auto& global_db = db.container();
        auto& global_ms = ms.container();
        smp::invoke_on_all([&global_db, &vbw, &global_ms] {
            return global_ms.local().register_stream_blob([&global_db, &vbw, &global_ms](const rpc::client_info& cinfo, streaming::stream_blob_meta meta, rpc::source<streaming::stream_blob_cmd_data> source) {
                const auto& from = cinfo.retrieve_auxiliary<locator::host_id>("host_id");
                auto sink = global_ms.local().make_sink_for_stream_blob(source);
                (void)stream_blob_handler(global_db.local(), vbw.local(), global_ms.local(), from, meta, sink, source).handle_exception([sink, source, ms = global_ms.local().shared_from_this()] (std::exception_ptr eptr) {
                    testlog.warn("Failed to run stream blob handler: {}", eptr);
                });
                return make_ready_future<rpc::sink<streaming::stream_blob_cmd_data>>(sink);
            });
        }).get();

        env.execute_cql("CREATE KEYSPACE ks_outside WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'initial': 1};").get();
        env.execute_cql("CREATE TABLE ks_outside.cf (pk text PRIMARY KEY, v int);").get();
        for (int i = 0; i < 10; i++) {
            env.execute_cql(format("INSERT INTO ks_outside.cf (pk, v) VALUES ('key_{}', {});", i, i * 10)).get();
        }
        auto& table = db.find_column_family("ks_outside", "cf");
        table.flush().get();
        const auto schema = table.schema();
        table.disable_auto_compaction().get();
        const auto before = table.get_sstables()->size();
        BOOST_REQUIRE_GT(before, 0);

        streaming::stream_files_request req;
        req.ops_id = streaming::file_stream_id::create_random_id();
        req.keyspace_name = schema->ks_name();
        req.table_name = schema->cf_name();
        req.table = schema->id();
        req.range = dht::token_range::make_open_ended_both_sides();
        req.targets = {streaming::node_and_shard{db.get_token_metadata().get_my_id(), this_shard_id()}};
        req.topo_guard = service::null_topology_guard;

        // The table streams its sstables to itself. They come back to the caller, and the
        // table doesn't get a second copy.
        auto received = streaming::receive_tablet_stream(req.ops_id, streaming::keep_outside_table::yes, [&] () -> future<> {
            co_await streaming::tablet_stream_files_handler(db, ms, req, {});
        }).get();
        BOOST_REQUIRE_EQUAL(received.size(), before);
        BOOST_REQUIRE_EQUAL(table.get_sstables()->size(), before);
        for (auto& sst : received) {
            sst->unlink().get();
        }

        // Without the flag the table gets them.
        req.ops_id = streaming::file_stream_id::create_random_id();
        received = streaming::receive_tablet_stream(req.ops_id, streaming::keep_outside_table::no, [&] () -> future<> {
            co_await streaming::tablet_stream_files_handler(db, ms, req, {});
        }).get();
        BOOST_REQUIRE(received.empty());
        BOOST_REQUIRE_EQUAL(table.get_sstables()->size(), 2 * before);

        // With the flag, a stream which fails after the files arrived leaves nothing behind.
        const auto dir = std::filesystem::path((*table.get_sstables()->begin())->toc_filename().format()).parent_path();
        auto count_files = [&] {
            return std::ranges::distance(std::filesystem::directory_iterator(dir), std::filesystem::directory_iterator());
        };
        const auto files_before = count_files();
        req.ops_id = streaming::file_stream_id::create_random_id();
        BOOST_REQUIRE_EXCEPTION(streaming::receive_tablet_stream(req.ops_id, streaming::keep_outside_table::yes, [&] () -> future<> {
            co_await streaming::tablet_stream_files_handler(db, ms, req, {});
            BOOST_REQUIRE_GT(count_files(), files_before);
            throw std::runtime_error("the source failed");
        }).get(), std::runtime_error, exception_predicate::message_equals("the source failed"));
        BOOST_REQUIRE_EQUAL(table.get_sstables()->size(), 2 * before);
        BOOST_REQUIRE_EQUAL(count_files(), files_before);

        smp::invoke_on_all([&global_ms] {
            return global_ms.local().unregister_stream_blob();
        }).get();
    }, cfg).get();
}

// A stream which fails in the middle of an sstable leaves only its temporary TOC behind,
// which makes the next start delete whatever is left of it.
SEASTAR_THREAD_TEST_CASE(test_sstable_stream_kept_outside_table_fails_midway) {
    cql_test_config cfg;
    cfg.ms_listen = true;
    do_with_cql_env_thread([] (cql_test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        auto& db = env.local_db();
        auto& ms = env.get_messaging_service().local();
        auto& vbw = env.view_building_worker();
        auto& global_db = db.container();
        auto& global_ms = ms.container();
        smp::invoke_on_all([&global_db, &vbw, &global_ms] {
            return global_ms.local().register_stream_blob([&global_db, &vbw, &global_ms](const rpc::client_info& cinfo, streaming::stream_blob_meta meta, rpc::source<streaming::stream_blob_cmd_data> source) {
                const auto& from = cinfo.retrieve_auxiliary<locator::host_id>("host_id");
                auto sink = global_ms.local().make_sink_for_stream_blob(source);
                (void)stream_blob_handler(global_db.local(), vbw.local(), global_ms.local(), from, meta, sink, source).handle_exception([sink, source, ms = global_ms.local().shared_from_this()] (std::exception_ptr eptr) {
                    testlog.warn("Failed to run stream blob handler: {}", eptr);
                });
                return make_ready_future<rpc::sink<streaming::stream_blob_cmd_data>>(sink);
            });
        }).get();

        env.execute_cql("CREATE KEYSPACE ks_midway WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "AND tablets = {'initial': 1};").get();
        // From src to dst, so that the received files don't take the names of the sent ones.
        env.execute_cql("CREATE TABLE ks_midway.src (pk text PRIMARY KEY, v int);").get();
        env.execute_cql("CREATE TABLE ks_midway.dst (pk text PRIMARY KEY, v int);").get();
        for (int i = 0; i < 10; i++) {
            env.execute_cql(format("INSERT INTO ks_midway.src (pk, v) VALUES ('key_{}', {});", i, i * 10)).get();
        }
        auto& table = db.find_column_family("ks_midway", "src");
        table.flush().get();
        table.disable_auto_compaction().get();
        auto snapshots = table.take_storage_snapshot(dht::token_range::make_open_ended_both_sides()).get();
        BOOST_REQUIRE_EQUAL(snapshots.size(), 1);
        auto& snapshot = snapshots.front();
        auto& dst = db.find_column_family("ks_midway", "dst");
        const auto ks_dir = std::filesystem::path(snapshot.sst->toc_filename().format()).parent_path().parent_path();
        const auto dir = std::ranges::find_if(std::filesystem::directory_iterator(ks_dir), [] (const auto& e) {
            return e.path().filename().string().starts_with("dst-");
        })->path();
        auto list_files = [&] {
            std::set<std::string> ret;
            for (const auto& entry : std::filesystem::directory_iterator(dir)) {
                if (entry.is_regular_file()) {
                    ret.insert(entry.path().filename().string());
                }
            }
            return ret;
        };
        const auto files_before = list_files();

        // The index is corrupt. It is sent after the data file, which has arrived by then.
        auto permit = db.obtain_reader_permit(table, "test_stream", db::no_timeout, {}).get();
        std::list<stream_blob_info> files;
        for (auto& source : sstables::create_stream_sources(snapshot, permit).get()) {
            auto& info = files.emplace_back();
            info.filename = source->component_basename();
            info.fops = file_ops::stream_sstables;
            const auto type = source->type();
            auto src = type == index_component_of(snapshot.sst)
                    ? make_corrupted_sstable_stream_source(std::move(source), snapshot.sst, type)
                    : std::move(source);
            info.source = [src = std::move(src)] (const file_input_stream_options& foptions) mutable -> future<input_stream<char>> {
                co_return co_await src->input(foptions);
            };
        }
        files.back().fops = file_ops::load_sstables;

        const auto ops_id = file_stream_id::create_random_id();
        const std::vector<node_and_shard> targets{node_and_shard{db.get_token_metadata().get_my_id(), this_shard_id()}};
        BOOST_REQUIRE_THROW(streaming::receive_tablet_stream(ops_id, streaming::keep_outside_table::yes, [&] () -> future<> {
            co_await tablet_stream_files(ms, std::move(files), targets, dst.schema()->id(), ops_id,
                    service::null_topology_guard, stream_reason::snapshot_transfer, false);
        }).get(), std::exception);

        // The handler of the corrupt file removes it by itself, maybe a moment later.
        std::set<std::string> left;
        BOOST_REQUIRE_MESSAGE(eventually_true([&] {
            left.clear();
            std::ranges::set_difference(list_files(), files_before, std::inserter(left, left.end()));
            return std::ranges::all_of(left, [] (const std::string& name) { return name.ends_with("-TOC.txt.tmp"); });
        }), fmt::format("the failed stream left {}", left));

        smp::invoke_on_all([&global_ms] {
            return global_ms.local().unregister_stream_blob();
        }).get();
    }, cfg).get();
}

// S3 variants: exercise reading SSTables from object storage.  Corruption
// tests are omitted because the corruption helpers use local-filesystem I/O.
SEASTAR_THREAD_TEST_CASE(test_sstable_stream_compressed_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    auto so = make_test_object_storage_options("S3");
    test_sstable_stream(compress_sstable::yes, nullptr, "", make_object_storage_test_config(so), make_storage_clause(so));
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_uncompressed_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    auto so = make_test_object_storage_options("S3");
    test_sstable_stream(compress_sstable::no, nullptr, "", make_object_storage_test_config(so), make_storage_clause(so));
}

SEASTAR_FIXTURE_TEST_CASE(test_sstable_stream_compressed_gcs, gcs_fixture,
        *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    auto so = make_test_object_storage_options("GS");
    auto cfg = make_object_storage_test_config(so);
    cfg.ms_listen = true;
    return do_with_cql_env([so = std::move(so)](cql_test_env& env) {
        return do_test_sstable_stream(env, compress_sstable::yes, nullptr, "", make_storage_clause(so));
    }, cfg);
}

SEASTAR_FIXTURE_TEST_CASE(test_sstable_stream_uncompressed_gcs, gcs_fixture,
        *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    auto so = make_test_object_storage_options("GS");
    auto cfg = make_object_storage_test_config(so);
    cfg.ms_listen = true;
    return do_with_cql_env([so = std::move(so)](cql_test_env& env) {
        return do_test_sstable_stream(env, compress_sstable::no, nullptr, "", make_storage_clause(so));
    }, cfg);
}

// Exercise the clone-based object-storage streaming path.
// This verifies that tablet_stream_files_handler correctly detects the
// object-storage table and sends per-SSTable CLONE_SSTABLE RPCs (via
// the clone_sstable_handler) instead of byte-streaming via STREAM_BLOB.
static future<>
do_test_clone_path_stream(cql_test_env& env, compress_sstable compress, sstring storage_clause) {
    auto& db = env.local_db();
    auto& ms = env.get_messaging_service().local();
    auto& sharded_vbw = env.view_building_worker();

    // Create keyspace with tablets + object storage.
    sstring ks_stmt = format(
            "CREATE KEYSPACE ks_clone WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}} "
            "AND tablets = {{'initial': 1}} AND {}", storage_clause);
    co_await env.execute_cql(ks_stmt + ";");
    if (compress) {
        co_await env.execute_cql("CREATE TABLE ks_clone.cf (pk text PRIMARY KEY, v int);");
    } else {
        co_await env.execute_cql("CREATE TABLE ks_clone.cf (pk text PRIMARY KEY, v int) WITH compression = { 'sstable_compression' : '' };");
    }

    for (int i = 0; i < 10; i++) {
        co_await env.execute_cql(format("INSERT INTO ks_clone.cf (pk, v) VALUES ('key_{}', {});", i, i * 10));
    }

    auto& table = db.find_column_family("ks_clone", "cf");
    co_await table.flush();
    auto schema = table.schema();

    // Verify the table uses object storage and tablets.
    BOOST_REQUIRE(table.get_storage_options().is_object_storage_type());
    BOOST_REQUIRE(table.uses_tablets());

    // Get the tablet map and derive a token range for the first tablet.
    auto& tmap = table.get_effective_replication_map()->get_token_metadata().tablets().get_tablet_map(schema->id());
    BOOST_REQUIRE_GT(tmap.tablet_count(), 0);
    auto tid = tmap.first_tablet();
    auto range = tmap.get_token_range(tid);

    // Build a stream_files_request — tablet_stream_files_handler will
    // detect the object-storage table and use the clone path.
    auto hostid = db.get_token_metadata().get_my_id();
    auto ops_id = streaming::file_stream_id::create_random_id();

    streaming::stream_files_request req;
    req.ops_id = ops_id;
    req.keyspace_name = schema->ks_name();
    req.table_name = schema->cf_name();
    req.table = schema->id();
    req.range = range;
    req.targets = {streaming::node_and_shard{hostid, 0}};
    req.topo_guard = service::null_topology_guard;

    co_await streaming::mark_tablet_stream_start(ops_id);
    auto resp = co_await streaming::tablet_stream_files_handler(db, sharded_vbw.local(), ms, std::move(req));
    co_await streaming::mark_tablet_stream_done(ops_id);

    // In clone mode zero payload bytes are transferred over the wire;
    // only server-side copies are performed on the destination.
    testlog.info("do_test_clone_path_stream[{}] stream_bytes={}", ops_id, resp.stream_bytes);
    BOOST_REQUIRE_EQUAL(resp.stream_bytes, 0);

    // Verify the cloned data is actually readable on the destination.
    auto result = co_await env.execute_cql("SELECT COUNT(*) FROM ks_clone.cf;");
    assert_that(result).is_rows().with_size(1).with_row({{long_type->decompose(int64_t(10))}});
}

// S3 clone-path test (compressed)
SEASTAR_THREAD_TEST_CASE(test_clone_path_stream_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    auto so = make_test_object_storage_options("S3");
    auto cfg = make_object_storage_test_config(so);
    cfg.ms_listen = true;
    cfg.initial_tablets = 1;
    do_with_cql_env_thread([so = std::move(so)](cql_test_env& env) {
        do_test_clone_path_stream(env, compress_sstable::yes, make_storage_clause(so)).get();
    }, cfg).get();
}

// S3 clone-path test (uncompressed)
SEASTAR_THREAD_TEST_CASE(test_clone_path_stream_uncompressed_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    auto so = make_test_object_storage_options("S3");
    auto cfg = make_object_storage_test_config(so);
    cfg.ms_listen = true;
    cfg.initial_tablets = 1;
    do_with_cql_env_thread([so = std::move(so)](cql_test_env& env) {
        do_test_clone_path_stream(env, compress_sstable::no, make_storage_clause(so)).get();
    }, cfg).get();
}

// GCS clone-path test (compressed)
// Note: GCS tests use SEASTAR_FIXTURE_TEST_CASE (async coroutine) because
// gcs_fixture requires it, while S3 tests use SEASTAR_THREAD_TEST_CASE
// (threaded).  This is a consequence of the fixture, not a deliberate
// semantic distinction — both exercise the same streaming code paths.
SEASTAR_FIXTURE_TEST_CASE(test_clone_path_stream_gcs, gcs_fixture,
        *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    auto so = make_test_object_storage_options("GS");
    auto cfg = make_object_storage_test_config(so);
    cfg.ms_listen = true;
    cfg.initial_tablets = 1;
    return do_with_cql_env([so = std::move(so)](cql_test_env& env) {
        return do_test_clone_path_stream(env, compress_sstable::yes, make_storage_clause(so));
    }, cfg);
}

// GCS clone-path test (uncompressed)
SEASTAR_FIXTURE_TEST_CASE(test_clone_path_stream_uncompressed_gcs, gcs_fixture,
        *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    auto so = make_test_object_storage_options("GS");
    auto cfg = make_object_storage_test_config(so);
    cfg.ms_listen = true;
    cfg.initial_tablets = 1;
    return do_with_cql_env([so = std::move(so)](cql_test_env& env) {
        return do_test_clone_path_stream(env, compress_sstable::no, make_storage_clause(so));
    }, cfg);
}

// tests that a ranged_source counts any skipped data into
// remaining "len" (available data)
SEASTAR_TEST_CASE(test_ranged_data_source_skip) {

    constexpr size_t n_bufs = 30;
    constexpr size_t buf_len = 4096;

    std::vector<temporary_buffer<char>> src;
    src.reserve(n_bufs);

    for (size_t i = 0; i < n_bufs; ++i) {
        auto rnd = tests::random::get_bytes(buf_len);
        temporary_buffer<char> buf(reinterpret_cast<char*>(rnd.data()), rnd.size());
        src.emplace_back(std::move(buf));
    }

    auto size = n_bufs * buf_len;
    auto off = 1756u;
    auto len = size - 2*off;

    auto wrapped = create_ranged_source(create_memory_source(std::move(src)), off, len);

    input_stream<char> in(std::move(wrapped));
    co_await in.skip(off);

    auto buf = co_await in.read_exactly(len); 

    // ensure we did in fact only get (len - off) bytes from the read.
    // i.e. ranged_source limited the available bytes correctly
    BOOST_REQUIRE_LT(buf.size(), len);
    BOOST_REQUIRE_EQUAL(buf.size(), len - off);
}

static future<>
do_test_sstable_stream_receiver_corruption(cql_test_env& env, std::optional<component_type> corrupted_component, compress_sstable compress, bool expected_error) {
    sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
    bool verb_register = false;
    auto ops_id = file_stream_id::create_random_id();
    auto& db = env.local_db();
    auto& ms = env.get_messaging_service().local();
    auto& vbw = env.view_building_worker();
    auto& global_db = db.container();
    auto& global_ms = ms.container();
    int n_retries = 0;
    bool sender_error = false;
    do {
        try {
            if (!verb_register) {
                co_await smp::invoke_on_all([&global_db, &vbw, &global_ms] {
                    return global_ms.local().register_stream_blob([&global_db, &vbw, &global_ms](const rpc::client_info& cinfo, streaming::stream_blob_meta meta, rpc::source<streaming::stream_blob_cmd_data> source) {
                        const auto& from = cinfo.retrieve_auxiliary<locator::host_id>("host_id");
                        auto sink = global_ms.local().make_sink_for_stream_blob(source);
                        (void)stream_blob_handler(global_db.local(), vbw.local(), global_ms.local(), from, meta, sink, source).handle_exception([sink, source, ms = global_ms.local().shared_from_this()] (std::exception_ptr eptr) {
                                testlog.warn("Failed to run stream blob handler: {}", eptr);
                        });
                        return make_ready_future<rpc::sink<streaming::stream_blob_cmd_data>>(sink);
                    });
                });
            }
            verb_register = true;

            sstring ks_stmt = "CREATE KEYSPACE ks_test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}";

            co_await env.execute_cql(ks_stmt + ";");
            if (compress) {
                co_await env.execute_cql("CREATE TABLE ks_test.cf (pk text PRIMARY KEY, v int);");
            } else {
                co_await env.execute_cql("CREATE TABLE ks_test.cf (pk text PRIMARY KEY, v int) WITH compression = { 'sstable_compression' : '' };");
            }

            for (int i = 0; i < 10; i++) {
                co_await env.execute_cql(format("INSERT INTO ks_test.cf (pk, v) VALUES ('key_{}', {});", i, i * 10));
            }

            auto& table = db.find_column_family("ks_test", "cf");
            co_await table.flush();
            auto schema = table.schema();

            auto range = dht::token_range::make_open_ended_both_sides();
            auto sstables = co_await table.take_storage_snapshot(range);

            BOOST_REQUIRE_GT(sstables.size(), 0);

            auto table_id = schema->id();
            auto files = std::list<stream_blob_info>();
            auto hostid = db.get_token_metadata().get_my_id();
            seastar::shard_id dst_shard_id = 0;

            co_await mark_tablet_stream_start(ops_id);
            auto targets = std::vector<node_and_shard>{node_and_shard{hostid, dst_shard_id}};
            auto permit = co_await db.obtain_reader_permit(table, "test_stream", db::no_timeout, {});

            auto sst_snapshot = sstables.front();
            auto sources = co_await sstables::create_stream_sources(sst_snapshot, permit);

            // The index lives in a different component depending on the sstable
            // format, so resolve it now that we have the sstable at hand.
            if (corrupted_component == component_type::Index) {
                corrupted_component = index_component_of(sst_snapshot.sst);
            }

            for (auto& source : sources) {
                auto& info = files.emplace_back();
                info.filename = source->component_basename();
                info.fops = file_ops::stream_sstables;

                auto type = source->type();
                std::unique_ptr<sstable_stream_source> maybe_corrupted_source;
                if (corrupted_component && type == *corrupted_component) {
                    maybe_corrupted_source = make_corrupted_sstable_stream_source(std::move(source), sst_snapshot.sst, type);
                } else {
                    maybe_corrupted_source = std::move(source);
                }
                info.source = [source = std::move(maybe_corrupted_source)](const file_input_stream_options& foptions) mutable -> future<input_stream<char>> {
                    co_return co_await source->input(foptions);
                };
            }

            BOOST_REQUIRE(!files.empty());

            files.back().fops = file_ops::load_sstables;

            size_t stream_bytes = co_await tablet_stream_files(ms, std::move(files), targets, table_id, ops_id, service::null_topology_guard, stream_reason::tablet_migration, false);
            co_await mark_tablet_stream_done(ops_id);
            testlog.info("do_test_sstable_stream_receiver_corruption[{}] status=ok stream_bytes={}", ops_id, stream_bytes);
        } catch (seastar::rpc::stream_closed&) {
            testlog.warn("do_test_sstable_stream_receiver_corruption[{}] status=fail error={} retry={}", ops_id, std::current_exception(), n_retries++);
            if (n_retries < 3) {
                testlog.info("Retrying send");
                continue;
            }
        } catch (const std::exception& e) {
            testlog.info("Sender failed with {}", e);
            sender_error = true;
        }
    } while (false);

    BOOST_REQUIRE_EQUAL(sender_error, expected_error);

    auto receiver_malformed_sstables_caught = utils::get_local_injector().enter_count("stream_blob_handler_malformed_sstable_caught");
    if (expected_error) {
        BOOST_REQUIRE_GT(receiver_malformed_sstables_caught, 0);
    } else {
        BOOST_REQUIRE_EQUAL(receiver_malformed_sstables_caught, 0);
    }

    if (verb_register) {
        co_await smp::invoke_on_all([&global_ms] {
            return global_ms.local().unregister_stream_blob();
        });
    }
}

static void test_sstable_stream_receiver_corruption(std::optional<component_type> corrupted_type, compress_sstable compress = compress_sstable::yes, bool expected_error = true) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return;
#endif
    cql_test_config cfg{};
    cfg.ms_listen = true;
    do_with_cql_env_thread([&](cql_test_env& env) {
        scoped_error_injection receiver_caught_error_injection("stream_blob_handler_malformed_sstable_caught");
        do_test_sstable_stream_receiver_corruption(env, corrupted_type, compress, expected_error).get();
    }, cfg).get();
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_receiver_corruption_scylla) {
    test_sstable_stream_receiver_corruption(component_type::Scylla);
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_receiver_corruption_statistics) {
    test_sstable_stream_receiver_corruption(component_type::Statistics);
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_receiver_corruption_index) {
    test_sstable_stream_receiver_corruption(component_type::Index);
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_receiver_corruption_compressed_data) {
    test_sstable_stream_receiver_corruption(component_type::Data, compress_sstable::yes);
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_receiver_corruption_uncompressed_data) {
    test_sstable_stream_receiver_corruption(component_type::Data, compress_sstable::no);
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_receiver_no_corruption_compressed) {
    test_sstable_stream_receiver_corruption(std::nullopt, compress_sstable::yes, false);
}

SEASTAR_THREAD_TEST_CASE(test_sstable_stream_receiver_no_corruption_uncompressed) {
    test_sstable_stream_receiver_corruption(std::nullopt, compress_sstable::no, false);
}