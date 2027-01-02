/*
 * Copyright (C) 2016-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>

#include <stdint.h>
#include <sys/stat.h>
#include <fstream>
#include <random>
#include <regex>

#include <seastar/core/future-util.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/util/defer.hh>
#include <seastar/net/dns.hh>
#include <seastar/net/tls.hh>
#include <seastar/http/client.hh>
#include <seastar/http/request.hh>

#include <seastar/testing/test_case.hh>
#include <seastar/testing/test_fixture.hh>
#include <seastar/testing/thread_test_case.hh>

#include <fmt/ranges.h>

#include "ent/encryption/azure_host.hh"
#include "ent/encryption/encryption.hh"
#include "ent/encryption/symmetric_key.hh"
#include "ent/encryption/local_file_provider.hh"
#include "ent/encryption/encryption_exceptions.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/test_utils.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/cql_assertions.hh"
#include "test/lib/exception_utils.hh"
#include "test/lib/log.hh"
#include "test/lib/proc_utils.hh"
#include "test/lib/aws_kms_fixture.hh"
#include "test/lib/azure_kms_fixture.hh"
#include "test/lib/gcp_kms_fixture.hh"
#include "db/config.hh"
#include "db/data_key_provider.hh"
#include "db/extensions.hh"
#include "db/system_keyspace.hh"
#include "db/commitlog/commitlog.hh"
#include "db/commitlog/commitlog_replayer.hh"
#include "init.hh"
#include "schema/schema_builder.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include "compaction/compaction_manager.hh"
#include "tasks/types.hh"
#include "cql3/untyped_result_set.hh"
#include "utils/error_injection.hh"
#include "utils/UUID_gen.hh"
#include "utils/rjson.hh"
#include "utils/http.hh"
#include "utils/azure/identity/exceptions.hh"
#include "utils/azure/identity/managed_identity_credentials.hh"
#include "utils/azure/identity/service_principal_credentials.hh"
#include "replica/database.hh"
#include "service/client_state.hh"
#include "cql3/query_processor.hh"
#include "debug.hh"

using namespace std::chrono_literals;

using namespace encryption;
namespace fs = std::filesystem;

using test_hook = std::function<void(cql_test_env&)>;

struct test_provider_args {
    const tmpdir& tmp;
    std::string options;
    std::string extra_yaml = {};
    unsigned n_tables = 1;
    unsigned n_restarts = 1; 
    std::string explicit_provider = {};

    test_hook before_create_table;
    test_hook after_create_table;
    test_hook after_insert;
    test_hook on_insert_exception;

    test_hook before_verify;

    std::optional<timeout_config> timeout;
};

static void do_create_and_insert(cql_test_env& env, const test_provider_args& args, const std::string& pk, const std::string& v) {
    for (auto i = 0u; i < args.n_tables; ++i) {
        if (args.before_create_table) {
            testlog.debug("Calling before create table");
            args.before_create_table(env);
        }
        if (args.options.empty()) {
            env.execute_cql(fmt::format("create table t{} (pk text primary key, v text)", i)).get();
        } else {
            env.execute_cql(fmt::format("create table t{} (pk text primary key, v text) WITH scylla_encryption_options={{{}}}", i, args.options)).get();
        }

        if (args.after_create_table) {
            testlog.debug("Calling after create table");
            args.after_create_table(env);
        }
        try {
            env.execute_cql(fmt::format("insert into ks.t{} (pk, v) values ('{}', '{}')", i, pk, v)).get();
        } catch (...) {
            testlog.info("Insert error {}. Notifying.", std::current_exception());
            args.on_insert_exception(env);
            throw;
        }
        if (args.after_insert) {
            testlog.debug("Calling after insert");
            args.after_insert(env);
        }
    }
}

static future<> test_provider(const test_provider_args& args) {
    auto make_config = [&] {
        auto ext = std::make_shared<db::extensions>();
        auto cfg = seastar::make_shared<db::config>(ext);
        cfg->data_file_directories({args.tmp.path().string()});

        {
            boost::program_options::options_description desc;
            boost::program_options::options_description_easy_init init(&desc);
            configurable::append_all(*cfg, init);
        }
        if (!args.extra_yaml.empty()) {
            cfg->read_from_yaml(args.extra_yaml);
        }

        return std::make_tuple(cfg, ext);
    };

    std::string pk = "apa";
    std::string v = "ko";

    {
        auto [cfg, ext] = make_config();

        co_await do_with_cql_env_thread([&] (cql_test_env& env) {
            do_create_and_insert(env, args, pk, v);
        }, cfg, {}, cql_test_init_configurables{ *ext });
    }


    for (auto rs = 0u; rs < args.n_restarts; ++rs) {
        auto [cfg, ext] = make_config();

        co_await do_with_cql_env_thread([&] (cql_test_env& env) {
            if (args.before_verify) {
                testlog.debug("Calling after second start");
                args.before_verify(env);
            }
            for (auto i = 0u; i < args.n_tables; ++i) {
                require_rows(env, fmt::format("select * from ks.t{}", i), {{utf8_type->decompose(pk), utf8_type->decompose(v)}});

                auto provider = args.explicit_provider;

                // check that all sstables have the defined provider class (i.e. are encrypted using correct optons)
                if (provider.empty() && args.options.find("'key_provider'") != std::string::npos) {
                    static std::regex ex(R"foo('key_provider'\s*:\s*'(\w+)')foo");

                    std::smatch m;
                    BOOST_REQUIRE(std::regex_search(args.options.begin(), args.options.end(), m, ex));
                    provider = m[1].str();
                    BOOST_REQUIRE(!provider.empty());
                }
                if (!provider.empty()) {
                    env.db().invoke_on_all([&](replica::database& db) {
                        auto& cf = db.find_column_family("ks", "t" + std::to_string(i));
                        auto sstables = cf.get_sstables_including_compacted_undeleted();

                        if (sstables) {
                            for (auto& t : *sstables) {
                                auto sst_provider = encryption::encryption_provider(*t);
                                BOOST_REQUIRE_EQUAL(provider, sst_provider);
                            }
                        }
                    }).get();
                }
            }
        }, cfg, {}, cql_test_init_configurables{ *ext });
    }
}

static future<> test_provider(const std::string& options, const tmpdir& tmp, const std::string& extra_yaml = {}, unsigned n_tables = 1, unsigned n_restarts = 1, const std::string& explicit_provider = {}) {
    test_provider_args args{
        .tmp = tmp,
        .options = options,
        .extra_yaml = extra_yaml,
        .n_tables = n_tables, 
        .n_restarts = n_restarts, 
        .explicit_provider = explicit_provider
    };
    co_await test_provider(args);
}

auto get_metrics_value(std::string_view metric_name, const auto& all_metrics) {
    const auto& all_metadata = *all_metrics->metadata;
    const auto m = find_if(cbegin(all_metadata), cend(all_metadata), [&metric_name](const auto& x) {
        return x.mf.name == metric_name;
    });
    if (m == cend(all_metadata)) {
        throw std::invalid_argument("Could not find metric " + std::string(metric_name));
    }
    return all_metrics->values[distance(cbegin(all_metadata), m)].cbegin();
}

/**
 * Very simple test helper to do minimal verification that we update the key cache
 * metrics on key lookup using one of the caching providers. Just starts a scylla
 * with an encrypted CF, and after population verifies we did in fact touch the 
 * cache.
 */
static future<> test_key_cache_metrics(const std::string& options, const tmpdir& tmp, const std::string& extra_yaml = {}) {
    test_provider_args args{
        .tmp = tmp,
        .options = options,
        .extra_yaml = extra_yaml,
        .n_tables = 1, 
        .n_restarts = 0, 

        .after_insert = [&](cql_test_env&) {
            auto metrics = seastar::metrics::impl::get_values();
            auto hits = get_metrics_value("encryption_key_attr_cache_hits", metrics)->ui();
            auto misses = get_metrics_value("encryption_key_attr_cache_misses", metrics)->ui();
            auto blocks = get_metrics_value("encryption_key_attr_cache_blocked", metrics)->ui();

            BOOST_REQUIRE_GE(hits, 0); // can't guarantee a hit - might only do a single query
            BOOST_REQUIRE_GT(misses, 0); // but can guarantee a miss
            BOOST_REQUIRE_GT(blocks, 0); // and it will block.
        },
    };

    co_await test_provider(args);
}


static auto make_commitlog_config(const test_provider_args& args, const std::unordered_map<std::string, std::string>& scopts) {
    auto ext = std::make_shared<db::extensions>();
    auto cfg = seastar::make_shared<db::config>(ext);
    cfg->data_file_directories({args.tmp.path().string()});
    cfg->commitlog_sync("batch"); // just to make sure files are written

    boost::program_options::options_description desc;
    boost::program_options::options_description_easy_init init(&desc);
    configurable::append_all(*cfg, init);

    std::ostringstream ss;
    ss  << "system_info_encryption:" << std::endl
        << "    enabled: true" << std::endl
        << "    cipher_algorithm: AES/CBC/PKCS5Padding" << std::endl
        << "    secret_key_strength: 128" << std::endl
        ;

    for (auto& [k, v] : scopts) {
        ss << "    " << k << ": " << v << std::endl;
    }
    auto str = ss.str();
    cfg->read_from_yaml(str);

    if (!args.extra_yaml.empty()) {
        cfg->read_from_yaml(args.extra_yaml);
    }

    return std::make_tuple(cfg, ext);
}

static future<> test_encrypted_commitlog(const test_provider_args& args, std::unordered_map<std::string, std::string> scopts = {}) {
    fs::path clback = args.tmp.path() / "commitlog_back";

    std::string pk = "apa";
    std::string v = "ko";


    {
        auto [cfg, ext] = make_commitlog_config(args, scopts);

        cql_test_config cqlcfg(cfg);

        if (args.timeout) {
            cqlcfg.query_timeout = args.timeout;
        }

        co_await do_with_cql_env_thread([&] (cql_test_env& env) {
            do_create_and_insert(env, args, pk, v);
            fs::copy(fs::path(cfg->commitlog_directory()), clback);
        }, cqlcfg, {}, cql_test_init_configurables{ *ext });

    }

    {
        auto [cfg, ext] = make_commitlog_config(args, scopts);

        cql_test_config cqlcfg(cfg);

        if (args.timeout) {
            cqlcfg.query_timeout = args.timeout;
        }

        co_await do_with_cql_env_thread([&] (cql_test_env& env) {
            // Fake commitlog replay using the files copied.
            std::vector<sstring> paths;
            for (auto const& dir_entry : fs::directory_iterator{clback})  {
                auto p = dir_entry.path();
                try {
                    db::commitlog::descriptor d(p);
                    paths.emplace_back(std::move(p));
                } catch (...) {
                }
            }

            BOOST_REQUIRE(!paths.empty()); 

            auto rp = db::commitlog_replayer::create_replayer(env.db(), env.get_system_keyspace()).get();
            rp.recover(paths, db::commitlog::descriptor::FILENAME_PREFIX).get();

            // not really checking anything, but make sure we did not break anything.
            for (auto i = 0u; i < args.n_tables; ++i) {
                require_rows(env, fmt::format("select * from ks.t{}", i), {{utf8_type->decompose(pk), utf8_type->decompose(v)}});
            }
        }, cqlcfg, {}, cql_test_init_configurables{ *ext });
    }
}

static future<> test_encrypted_commitlog(const tmpdir& tmp, std::unordered_map<std::string, std::string> scopts = {}, const std::string& extra_yaml = {}, unsigned n_tables = 1) {
    test_provider_args args{
        .tmp = tmp,
        .extra_yaml = extra_yaml,
        .n_tables = n_tables, 
    };

    co_await test_encrypted_commitlog(args, std::move(scopts));
}

using scopts_map = std::unordered_map<std::string, std::string>;

static future<> test_broken_encrypted_commitlog(const test_provider_args& args, scopts_map scopts = {}) {
    std::string pk = "apa";
    std::string v = "ko";

    {
        auto [cfg, ext] = make_commitlog_config(args, scopts);

        cql_test_config cqlcfg(cfg);

        if (args.timeout) {
            cqlcfg.query_timeout = args.timeout;
        }

        co_await do_with_cql_env_thread([&] (cql_test_env& env) {
            do_create_and_insert(env, args, pk, v);
        }, cqlcfg, {}, cql_test_init_configurables{ *ext });
    }
}

class fake_proxy {
    seastar::server_socket _socket;
    socket_address _address;
    bool _go_on = true;
    bool _do_proxy = true;
    future<> _f;

    future<> run(std::string dst_endpoint) {
        auto info = utils::http::parse_simple_url(dst_endpoint);
        auto port = info.port;
        auto dst_addr = info.host;
        auto addr = co_await seastar::net::dns::resolve_name(dst_addr, seastar::net::inet_address::family::INET);
        std::vector<future<>> work;

        testlog.debug("Proxy {} -> {} ({}:{}/{}:{})", _address, dst_endpoint, dst_addr, port, addr, port);

        shared_ptr<seastar::tls::certificate_credentials> creds;
        if (info.is_https()) {
            creds = make_shared<seastar::tls::certificate_credentials>();
            co_await creds->set_system_trust();
        }

        while (_go_on) {
            try {
                auto client = co_await _socket.accept();
                auto dst = co_await (info.is_https()
                    ? seastar::tls::connect(creds, socket_address(addr, port), seastar::tls::tls_options{ .server_name = info.host })
                    : seastar::connect(socket_address(addr, port))
                );

                testlog.debug("Got proxy connection: {}->{}:{} ({})", client.remote_address, dst_addr, port, _do_proxy);

                auto f = [&]() -> future<> {
                    auto& s = client.connection;
                    auto& ldst = dst;
                    auto addr = client.remote_address;

                    auto do_io = [this, &addr, &dst_addr, port](connected_socket& src, connected_socket& dst) noexcept -> future<> {
                        try {
                            auto sin = src.input();
                            auto dout = output_stream<char>(dst.output().detach(), 1024);
                            // note: have to have differing conditions for proxying
                            // and shutdown, and need to check inside look, because
                            // kmip connector caches connection -> not new socket.
                            std::exception_ptr p;
                            try {
                                while (_go_on && _do_proxy && !sin.eof()) {
                                    auto buf = co_await sin.read();
                                    auto n = buf.size();
                                    testlog.trace("Read {} bytes: {}->{}:{}", n, addr, dst_addr, port);
                                    if (_do_proxy) {
                                        co_await dout.write(std::move(buf));
                                        co_await dout.flush();
                                        testlog.trace("Wrote {} bytes: {}->{}:{}", n, addr, dst_addr, port);
                                    }
                                }
                            } catch (...) {
                                p = std::current_exception();
                            }
                            co_await dout.flush();
                            co_await dout.close();
                            co_await sin.close();
                            if (p) {
                                std::rethrow_exception(p);
                            }
                        } catch (...) {
                            testlog.warn("Exception running proxy {}:{}->{}: {}", dst_addr, port, _address, std::current_exception());
                        }
                    };
                    co_await when_all(do_io(s, ldst), do_io(ldst, s));
                }();

                work.emplace_back(std::move(f));
            } catch (...) {
                testlog.warn("Exception running proxy {}: {}", _address, std::current_exception());
            }
        }

        for (auto&& f : work) {
            try {
                co_await std::move(f);
            } catch (...) {
            }
        }
    }
public:
    fake_proxy(std::string endpoint)
        : _socket(seastar::listen(socket_address(0x7f000001, 0)))
        , _address(_socket.local_address())
        , _f(run(std::move(endpoint)))
    {}

    const socket_address& address() const {
        return _address;
    }
    void enable(bool b) {
        _do_proxy = b;
        testlog.info("Set proxy {} enabled = {}", _address, b);
    }
    future<> stop() {
        if (std::exchange(_go_on, false)) {
            testlog.info("Stopping proxy {}", _address);
            _socket.abort_accept();
            co_await std::move(_f);
        }
    }
};

/**
 * Tests that a network error in key resolution (in commitlog in this case) results in a non-fatal, non-isolating
 * exception, i.e. an eventual write error.
 */
static future<> network_error_test_helper(const tmpdir& tmp, const std::string& endpoint, std::function<std::tuple<scopts_map, std::string>(const fake_proxy&)> make_opts) {
    fake_proxy proxy(endpoint);
    std::exception_ptr p;
    try {
        auto [scopts, yaml] = make_opts(proxy);

        test_provider_args args{
            .tmp = tmp,
            .extra_yaml = yaml,
            .n_tables = 10, 
            .before_create_table = [&](auto& env) {
                // turn off proxy. all key resolution after this should fail
                proxy.enable(false);
                // wait for key cache expiry.
                seastar::sleep(10ms).get();
                // ensure commitlog will create a new segment on write -> eventual write failure
                env.db().invoke_on_all([](replica::database& db) {
                    return db.commitlog()->force_new_active_segment();
                }).get();
            },
            .on_insert_exception = [&](auto&&) {
                // once we get the exception we have to enable key resolution again, 
                // otherwise we can't shut down cql test env.
                proxy.enable(true);
            },
            .timeout = timeout_config{
                // set really low write timeouts so we get a failure (timeout)
                // when we fail to write to commitlog
                100ms, 100ms, 100ms, 100ms, 100ms, 100ms, 100ms
            },
        };

        BOOST_REQUIRE_THROW(
            co_await test_broken_encrypted_commitlog(args, scopts);
            , exceptions::mutation_write_timeout_exception
        );
    } catch (...) {
        p = std::current_exception();
    }

    co_await proxy.stop();

    if (p) {
        std::rethrow_exception(p);
    }
}

SEASTAR_TEST_CASE(test_local_file_provider) {
    tmpdir tmp;
    auto keyfile = tmp.path() / "secret_key";
    co_await test_provider(fmt::format("'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{}', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", keyfile.string()), tmp);
}

// The encryption options of a commitlog segment are stored in a hidden file next to it.
static fs::path encryption_options_file(const fs::path& segment) {
    return segment.parent_path() / ("." + segment.filename().native());
}

static std::string read_whole_file(const fs::path& path) {
    std::ifstream f(path);
    return std::string(std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>());
}

// A table that chooses Parquet sstables.
// File-level encryption wraps the Parquet Data file as it wraps any other
// component, so the Data file on disk is not a Parquet file, while writes,
// reads, checksum validation, compaction, and a restart work.
SEASTAR_TEST_CASE(test_parquet_sstables) {
    tmpdir tmp;
    const auto keyfile = tmp.path() / "secret_key";
    const auto options = fmt::format("'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{}', "
            "'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", keyfile.string());
    auto make_config = [&] {
        auto ext = std::make_shared<db::extensions>();
        auto cfg = seastar::make_shared<db::config>(ext);
        cfg->data_file_directories({tmp.path().string()});
        {
            boost::program_options::options_description desc;
            boost::program_options::options_description_easy_init init(&desc);
            configurable::append_all(*cfg, init);
        }
        cql_test_config test_cfg(cfg);
        test_cfg.test_sstable_data_format_default = "parquet";
        return std::make_tuple(test_cfg, ext);
    };
    auto flush = [] (cql_test_env& env) {
        env.db().invoke_on_all([] (replica::database& db) {
            return db.flush("ks", "t");
        }).get();
    };
    auto expected_rows = [] (int count) {
        std::vector<std::vector<bytes_opt>> rows;
        for (int pk = 0; pk < count; ++pk) {
            rows.push_back({int32_type->decompose(pk), utf8_type->decompose(fmt::format("value {}", pk))});
        }
        return rows;
    };
    // The live sstables of the table, which are all Parquet sstables whose
    // Data file does not start or end with the Parquet magic bytes, and
    // whose checksums are valid. Returns their count.
    auto check_sstables = [] (cql_test_env& env) {
        return env.db().map_reduce0([] (replica::database& db) -> future<size_t> {
            auto& t = db.find_column_family("ks", "t");
            size_t count = 0;
            for (const auto& sst : *t.get_sstables()) {
                BOOST_REQUIRE(sstables::has_parquet_data_file(sst->get_version()));
                BOOST_REQUIRE(!encryption::encryption_provider(*sst).empty());
                const auto data = read_whole_file(fs::path(fmt::to_string(sst->get_filename())));
                BOOST_REQUIRE_GE(data.size(), 8);
                BOOST_REQUIRE_NE(data.substr(0, 4), "PAR1");
                BOOST_REQUIRE_NE(data.substr(data.size() - 4), "PAR1");
                const auto res = co_await sstables::validate_checksums_and_digests(sst, db.get_reader_concurrency_semaphore().make_tracking_only_permit(
                        nullptr, "test", db::no_timeout, {}));
                BOOST_REQUIRE(res.status == sstables::validate_checksums_status::valid);
                BOOST_REQUIRE(res.has_checksum);
                ++count;
            }
            co_return count;
        }, size_t(0), std::plus<size_t>()).get();
    };

    {
        auto [cfg, ext] = make_config();
        co_await do_with_cql_env_thread([&] (cql_test_env& env) {
            env.execute_cql(fmt::format("CREATE TABLE ks.t (pk int PRIMARY KEY, v text) WITH scylla_encryption_options = {{{}}}", options)).get();
            // Compaction runs only when the test asks for it, so that it
            // does not remove the sstables that check_sstables() reads.
            env.db().invoke_on_all([] (replica::database& db) {
                return db.find_column_family("ks", "t").disable_auto_compaction();
            }).get();
            for (int round = 0; round < 2; ++round) {
                for (int pk = round * 50; pk < round * 50 + 50; ++pk) {
                    env.execute_cql(fmt::format("INSERT INTO ks.t (pk, v) VALUES ({}, 'value {}')", pk, pk)).get();
                }
                flush(env);
            }
            BOOST_REQUIRE_GT(check_sstables(env), 0);
            assert_that(env.execute_cql("SELECT pk, v FROM ks.t").get()).is_rows().with_rows_ignore_order(expected_rows(100));

            env.db().invoke_on_all([] (replica::database& db) {
                return db.find_column_family("ks", "t").compact_all_sstables(tasks::make_empty_task_info());
            }).get();
            BOOST_REQUIRE_GT(check_sstables(env), 0);
            assert_that(env.execute_cql("SELECT pk, v FROM ks.t").get()).is_rows().with_rows_ignore_order(expected_rows(100));
        }, cfg, {}, cql_test_init_configurables{ *ext });
    }
    {
        auto [cfg, ext] = make_config();
        co_await do_with_cql_env_thread([&] (cql_test_env& env) {
            env.db().invoke_on_all([] (replica::database& db) {
                return db.find_column_family("ks", "t").disable_auto_compaction();
            }).get();
            BOOST_REQUIRE_GT(check_sstables(env), 0);
            assert_that(env.execute_cql("SELECT pk, v FROM ks.t").get()).is_rows().with_rows_ignore_order(expected_rows(100));
        }, cfg, {}, cql_test_init_configurables{ *ext });
    }
}

// Writes a commitlog segment with a single entry to `dir` and returns its path.
static fs::path write_commitlog_segment(const fs::path& dir, const db::extensions& exts) {
    fs::create_directories(dir);

    db::commitlog::config cfg;
    cfg.commit_log_location = dir.native();
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.max_reserve_segments = 0;
    cfg.extensions = &exts;
    cfg.warn_about_segments_left_on_disk_after_shutdown = false;
    auto cl = db::commitlog::create_commitlog(std::move(cfg)).get();

    const sstring data = "data";
    // Release the handle without marking the data as flushed, so that the segment is kept on disk after shutdown.
    cl.add_mutation(table_id(utils::UUID_gen::get_time_UUID()), data.size(), db::commitlog::force_sync::yes, [&data] (db::commitlog::output& out) {
        out.write(data.data(), data.size());
    }).get().release();
    cl.shutdown().get();
    cl.release().get();

    std::vector<fs::path> segments;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().filename().native().starts_with(db::commitlog::descriptor::FILENAME_PREFIX)) {
            segments.push_back(entry.path());
        }
    }
    BOOST_REQUIRE_EQUAL(segments.size(), 1);
    return segments.front();
}

static size_t count_commitlog_entries(const fs::path& segment, const db::extensions* exts) {
    size_t count = 0;
    db::commitlog::read_log_file(segment.native(), db::commitlog::descriptor::FILENAME_PREFIX,
            [&count] (db::commitlog::buffer_and_replay_position) {
        ++count;
        return make_ready_future<>();
    }, 0, exts).get();
    return count;
}

static void check_rename_encrypted_commitlog_segment(const tmpdir& tmp, const db::extensions& exts,
        bool stale_options_file_in_destination) {
    BOOST_REQUIRE(!exts.commitlog_file_extensions().empty());

    const fs::path segment = write_commitlog_segment(tmp.path() / "src", exts);
    const std::string options = read_whole_file(encryption_options_file(segment));
    BOOST_REQUIRE(!options.empty());
    // Sanity check: the segment can't be read without its encryption options.
    BOOST_REQUIRE_EQUAL(count_commitlog_entries(segment, nullptr), size_t(0));

    const fs::path destination = tmp.path() / "dst" / segment.filename();
    fs::create_directories(destination.parent_path());
    if (stale_options_file_in_destination) {
        std::ofstream(encryption_options_file(destination)) << "stale";
    }

    db::commitlog::rename_segment(segment.native(), destination.native(), &exts).get();

    BOOST_REQUIRE(!fs::exists(segment));
    BOOST_REQUIRE(!fs::exists(encryption_options_file(segment)));
    BOOST_REQUIRE(fs::exists(destination));
    BOOST_REQUIRE(fs::exists(encryption_options_file(destination)));
    BOOST_REQUIRE_EQUAL(read_whole_file(encryption_options_file(destination)), options);
    BOOST_REQUIRE_EQUAL(count_commitlog_entries(destination, &exts), size_t(1));
}

static void check_rename_unencrypted_commitlog_segment(const tmpdir& tmp, const db::extensions& exts) {
    BOOST_REQUIRE(!exts.commitlog_file_extensions().empty());

    const db::extensions no_exts;
    const fs::path segment = write_commitlog_segment(tmp.path() / "src", no_exts);
    BOOST_REQUIRE(!fs::exists(encryption_options_file(segment)));
    // Sanity check: a segment without encryption options is read as unencrypted.
    BOOST_REQUIRE_EQUAL(count_commitlog_entries(segment, &exts), size_t(1));

    // A valid options file of another segment, so that the segment would be decrypted with it if it were kept.
    const fs::path other_segment = write_commitlog_segment(tmp.path() / "other", exts);
    const fs::path destination = tmp.path() / "dst" / segment.filename();
    fs::create_directories(destination.parent_path());
    fs::copy_file(encryption_options_file(other_segment), encryption_options_file(destination));

    db::commitlog::rename_segment(segment.native(), destination.native(), &exts).get();

    BOOST_REQUIRE(!fs::exists(segment));
    BOOST_REQUIRE(fs::exists(destination));
    BOOST_REQUIRE(!fs::exists(encryption_options_file(destination)));
    BOOST_REQUIRE_EQUAL(count_commitlog_entries(destination, &exts), size_t(1));
}

// Runs `f` with commitlog extensions that encrypt with the local key in `key_file`, generated if missing.
static void with_encrypted_commitlog_extensions(const tmpdir& tmp, const fs::path& key_file, std::function<void(const db::extensions&)> f) {
    test_provider_args args{ .tmp = tmp };
    auto [cfg, ext] = make_commitlog_config(args, {
        { "key_provider", "LocalFileSystemKeyProviderFactory" },
        { "secret_key_file", key_file.string() },
    });
    auto notify_set = configurable::init_all(*cfg, *ext).get();

    std::exception_ptr ex;
    try {
        f(*ext);
    } catch (...) {
        ex = std::current_exception();
    }
    notify_set.notify_all(configurable::system_state::stopped).get();
    if (ex) {
        std::rethrow_exception(std::move(ex));
    }
}

static void do_test_rename_commitlog_segment(std::function<void(const tmpdir&, const db::extensions&)> check) {
    tmpdir tmp;
    with_encrypted_commitlog_extensions(tmp, tmp.path() / "secret_key", [&] (const db::extensions& exts) {
        check(tmp, exts);
    });
}

// An encrypted commitlog segment moved with commitlog::rename_segment() must stay readable,
// i.e. its encryption options file must follow it.
SEASTAR_THREAD_TEST_CASE(test_rename_encrypted_commitlog_segment) {
    do_test_rename_commitlog_segment([] (const tmpdir& tmp, const db::extensions& exts) {
        check_rename_encrypted_commitlog_segment(tmp, exts, false);
    });
}

// A stale options file in the destination (e.g. left by an interrupted rename) must be replaced.
SEASTAR_THREAD_TEST_CASE(test_rename_encrypted_commitlog_segment_replaces_stale_options_file) {
    do_test_rename_commitlog_segment([] (const tmpdir& tmp, const db::extensions& exts) {
        check_rename_encrypted_commitlog_segment(tmp, exts, true);
    });
}

// A segment without an options file is read as unencrypted, so it must stay without one after the rename.
// A stale options file in the destination must be removed, or the segment would be decrypted with it.
SEASTAR_THREAD_TEST_CASE(test_rename_unencrypted_commitlog_segment_removes_stale_options_file) {
    do_test_rename_commitlog_segment(check_rename_unencrypted_commitlog_segment);
}

// Runs `f` on a new commitlog and shuts the commitlog down even when a check in `f` throws.
static void with_commitlog(db::commitlog::config cfg, std::function<void(db::commitlog&)> f) {
    auto cl = db::commitlog::create_commitlog(std::move(cfg)).get();
    std::exception_ptr ex;
    try {
        f(cl);
    } catch (...) {
        ex = std::current_exception();
    }
    cl.shutdown().get();
    cl.release().get();
    if (ex) {
        std::rethrow_exception(std::move(ex));
    }
}

static db::commitlog::config encrypted_commitlog_config(const fs::path& dir, const db::extensions& exts, bool use_o_dsync) {
    db::commitlog::config cfg;
    cfg.commit_log_location = dir.native();
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 64 * this_smp_shard_count();
    cfg.max_reserve_segments = 0;
    cfg.use_o_dsync = use_o_dsync;
    cfg.extensions = &exts;
    cfg.warn_about_segments_left_on_disk_after_shutdown = false;
    return cfg;
}

// Adds `n` entries of 1000 bytes, all in one segment, and returns the segment id. The handles are
// released without marking the data as flushed, so the segment is kept on disk after shutdown.
static db::segment_id_type add_entries_to_one_segment(db::commitlog& cl, size_t n) {
    const auto table = table_id(utils::UUID_gen::get_time_UUID());
    std::optional<db::segment_id_type> id;
    for (size_t i = 0; i < n; ++i) {
        db::rp_handle h = cl.add_mutation(table, 1000, db::commitlog::force_sync::yes, [] (db::commitlog::output& out) {
            out.fill('1', 1000);
        }).get();
        BOOST_REQUIRE_EQUAL(h.rp().id, id.value_or(h.rp().id));
        id = h.rp().id;
        h.release();
    }
    return *id;
}

static fs::path segment_path(const fs::path& dir, db::segment_id_type id) {
    return dir / std::string(db::commitlog::descriptor(id, db::commitlog::descriptor::FILENAME_PREFIX).filename());
}

struct read_back_result {
    size_t entries = 0;
    bool truncated = false; // the read ended on a sector of an older segment
    std::optional<sstring> error;
};

// Reads a segment as replay does. segment_truncation means the rest of the file belongs to an
// older segment, which is the end of the data. Any other segment_error is reported.
static read_back_result read_back_segment(const fs::path& segment, const db::extensions& exts) {
    read_back_result r;
    try {
        db::commitlog::read_log_file(segment.native(), db::commitlog::descriptor::FILENAME_PREFIX,
                [&r] (db::commitlog::buffer_and_replay_position) {
            ++r.entries;
            return make_ready_future<>();
        }, 0, &exts).get();
    } catch (db::commitlog::segment_truncation&) {
        r.truncated = true;
    } catch (db::commitlog::segment_error& e) {
        r.error = e.what();
    }
    return r;
}

// Reads back a newly created encrypted segment while it is still open, so it has no
// terminating zero sector, as after a crash. Past the last entry the file holds what was
// there before the segment's writes, and replay must read that as the end of the data.
// Regression test for SCYLLADB-6574.
static void check_read_back_new_encrypted_segment(bool use_o_dsync) {
    tmpdir tmp;
    with_encrypted_commitlog_extensions(tmp, tmp.path() / "secret_key", [&] (const db::extensions& exts) {
        const auto dir = tmp.path() / "commitlog";
        fs::create_directories(dir);
        with_commitlog(encrypted_commitlog_config(dir, exts, use_o_dsync), [&] (db::commitlog& cl) {
            constexpr size_t entries = 3;
            const auto r = read_back_segment(segment_path(dir, add_entries_to_one_segment(cl, entries)), exts);

            BOOST_REQUIRE_MESSAGE(!r.error, fmt::format("new segment, use_o_dsync={}: {}", use_o_dsync, r.error.value_or("")));
            BOOST_REQUIRE_EQUAL(r.entries, entries);
            BOOST_REQUIRE(!r.truncated);
        });
    });
}

// The pre-write fills a new O_DSYNC segment file before it is encrypted.
SEASTAR_THREAD_TEST_CASE(test_encrypted_commitlog_read_back_new_segment_odsync) {
    check_read_back_new_encrypted_segment(true);
}

// Without O_DSYNC a new segment file is only truncated to its full size.
SEASTAR_THREAD_TEST_CASE(test_encrypted_commitlog_read_back_new_segment) {
    check_read_back_new_encrypted_segment(false);
}

// A segment writes `old_entries` entries, and the commitlog stops without flushing them, so the
// file stays on disk, truncated to the written size. After a restart the test hands the file to
// delete_segments(), as startup replay does, the commitlog recycles it, and a new segment writes
// `new_entries` entries to the start of it. Each entry takes one sector.
// Regression test for SCYLLADB-6574.
static void check_read_back_recycled_encrypted_segment(size_t old_entries, size_t new_entries) {
    tmpdir tmp;
    const auto dir = tmp.path() / "commitlog";
    fs::create_directories(dir);
    const auto key = tmp.path() / "secret_key";

    fs::path old_segment;
    with_encrypted_commitlog_extensions(tmp, key, [&] (const db::extensions& exts) {
        with_commitlog(encrypted_commitlog_config(dir, exts, true), [&] (db::commitlog& cl) {
            old_segment = segment_path(dir, add_entries_to_one_segment(cl, old_entries));
        });
    });
    BOOST_REQUIRE(fs::exists(old_segment));
    struct stat old_stat;
    BOOST_REQUIRE_EQUAL(::stat(old_segment.c_str(), &old_stat), 0);
    // shutdown() truncated the old file to its written size, below the 1 MB segment size.
    BOOST_REQUIRE_LT(size_t(old_stat.st_size), size_t(1) << 20);

    with_encrypted_commitlog_extensions(tmp, key, [&] (const db::extensions& exts) {
        with_commitlog(encrypted_commitlog_config(dir, exts, true), [&] (db::commitlog& cl) {
            cl.delete_segments({old_segment.native()}).get();
            // The reserve segment (one slot, even with max_reserve_segments = 0) was allocated in a new
            // file at startup, before the old file was recycled. The next segment takes the recycled file.
            // An empty segment is not replaced, so write to the first one first.
            add_entries_to_one_segment(cl, 1);
            cl.force_new_active_segment().get();

            const auto segment = segment_path(dir, add_entries_to_one_segment(cl, new_entries));
            struct stat new_stat;
            BOOST_REQUIRE_EQUAL(::stat(segment.c_str(), &new_stat), 0);
            const auto r = read_back_segment(segment, exts);

            // A recycled file is renamed, so it keeps its inode.
            BOOST_REQUIRE_EQUAL(new_stat.st_ino, old_stat.st_ino);
            BOOST_REQUIRE_MESSAGE(!r.error, fmt::format("recycled segment: {}", r.error.value_or("")));
            BOOST_REQUIRE_EQUAL(r.entries, new_entries);
            // Below the old file size the next sector is an old one, which ends the read by its id.
            // Past the old size the pre-write filled the file with raw zeros before it was encrypted.
            BOOST_REQUIRE_EQUAL(r.truncated, new_entries < old_entries);
        });
    });
}

// The new segment ends inside the sectors of the old segment.
SEASTAR_THREAD_TEST_CASE(test_encrypted_commitlog_read_back_recycled_segment) {
    check_read_back_recycled_encrypted_segment(20, 3);
}

// The new segment grows past the size the old segment was truncated to at shutdown.
SEASTAR_THREAD_TEST_CASE(test_encrypted_commitlog_read_back_recycled_segment_past_old_size) {
    check_read_back_recycled_encrypted_segment(10, 30);
}

static void check_archive_encrypted_commitlog_segment(const tmpdir& tmp, const db::extensions& exts) {
    BOOST_REQUIRE(!exts.commitlog_file_extensions().empty());

    struct moving_archiver : public db::commitlog::segment_archiver {
        std::vector<sstring> moved;
        action on_segment_released(db::segment_id_type, uint64_t) noexcept override {
            return action::move;
        }
        void on_segment_moved(db::segment_id_type, const sstring& path, uint64_t) noexcept override {
            moved.push_back(path);
        }
        void on_segment_move_failed(db::segment_id_type) noexcept override {}
    } archiver;

    const fs::path dir = tmp.path() / "log";
    fs::create_directories(dir);
    db::commitlog::config cfg;
    cfg.commit_log_location = dir.native();
    cfg.commitlog_segment_size_in_mb = 1;
    cfg.commitlog_total_space_in_mb = 100 * this_smp_shard_count();
    cfg.extensions = &exts;
    auto cl = db::commitlog::create_commitlog(std::move(cfg)).get();
    auto stop_log = defer([&cl] () noexcept {
        cl.shutdown().get();
        cl.clear().get();
    });
    cl.set_archiver(&archiver);

    // Check that new entries can be read while the segment is being written.
    const auto table = table_id(utils::UUID_gen::get_time_UUID());
    const size_t entries = 5;
    db::rp_set handles;
    db::commitlog::replay_state state;
    uint64_t read_until = 0;
    for (size_t i = 0; i < entries; ++i) {
        const std::string data(1000 * (i + 1), 'a' + i);
        handles.put(cl.add_mutation(table, data.size(), db::commitlog::force_sync::yes, [&data] (db::commitlog::output& out) {
            out.write(data.data(), data.size());
        }).get());
        const auto segment = cl.synced_segments().front();
        BOOST_REQUIRE_GT(segment.synced_size, read_until);
        std::vector<std::string> found;
        db::commitlog::read_log_file_range(state, segment.path, db::commitlog::descriptor::FILENAME_PREFIX,
                [&found] (db::commitlog::buffer_and_replay_position entry) {
            auto& s = found.emplace_back();
            for (auto& frag : entry.buffer) {
                s.append(frag.get(), frag.size());
            }
            return make_ready_future<>();
        }, read_until, segment.synced_size, &exts).get();
        BOOST_REQUIRE(found == std::vector{data});
        read_until = segment.synced_size;
    }

    // Check that the segment can still be read after it was moved to the
    // archive directory, with its encryption options.
    cl.force_new_active_segment().get();
    cl.discard_completed_segments(table, handles);
    cl.wait_for_pending_deletes().get();
    BOOST_REQUIRE_EQUAL(archiver.moved.size(), 1);
    const fs::path moved = std::string(archiver.moved[0]);
    BOOST_REQUIRE(fs::exists(encryption_options_file(moved)));
    BOOST_REQUIRE_EQUAL(count_commitlog_entries(moved, &exts), entries);
}

// An encrypted segment can be read while it is being written, and can be kept
// for an archiver.
SEASTAR_THREAD_TEST_CASE(test_archive_encrypted_commitlog_segment) {
    do_test_rename_commitlog_segment(check_archive_encrypted_commitlog_segment);
}

static std::string local_key_options(const fs::path& keyfile) {
    return fmt::format("'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{}', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", keyfile.string());
}

// Reproduces a bug where rewriting a single sstable component (as done when
// updating repaired_at, which rewrites Statistics via a special compaction)
// re-encodes the component according to the *current* encryption settings,
// which might be incompatible with the encryption settings used by all other
// components. When that happens, Statistics.db becomes effectively corrupted.
//
// The sstable is first written under `initial_options`, then the table is
// ALTERed to `altered_options`, then the Statistics component is rewritten and
// the sstable is reloaded from disk (forcing a fresh parse of Statistics).
// Before the fix, that would crash or throw an exception.
static future<> test_statistics_rewrite_encryption_mismatch(const tmpdir& tmp,
        const std::string& initial_options, const std::string& altered_options) {
    auto ext = std::make_shared<db::extensions>();
    auto cfg = seastar::make_shared<db::config>(ext);
    cfg->data_file_directories({tmp.path().string()});
    {
        boost::program_options::options_description desc;
        boost::program_options::options_description_easy_init init(&desc);
        configurable::append_all(*cfg, init);
    }

    co_await do_with_cql_env_thread([&] (cql_test_env& env) {
        auto with_clause = initial_options.empty()
            ? std::string()
            : fmt::format(" WITH scylla_encryption_options={{{}}}", initial_options);
        env.execute_cql(fmt::format("create table ks.t (pk text primary key, v text){}", with_clause)).get();
        env.execute_cql("insert into ks.t (pk, v) values ('pk0', 'v0')").get();

        // Produce an sstable, written under the initial encryption settings.
        env.db().invoke_on_all([] (replica::database& db) {
            return db.find_column_family("ks", "t").flush();
        }).get();

        // Diverge the schema's encryption from what the sstable was written with.
        // The on-disk sstables keep their original encryption, as recorded in
        // their scylla_metadata.
        env.execute_cql(fmt::format("alter table ks.t WITH scylla_encryption_options={{{}}}", altered_options)).get();

        env.db().invoke_on_all([] (replica::database& db) -> future<> {
            auto& cf = db.find_column_family("ks", "t");
            co_await cf.disable_auto_compaction();
            auto sstables = cf.get_sstables();
            for (auto sst : *sstables) {
                // Rewrite the Statistics component, as a repaired_at update does.
                auto modifier = [] (sstables::sstable& s) {
                    s.update_repaired_at(s.get_stats_metadata().repaired_at + 1);
                };
                auto filter = [&sst] (const sstables::shared_sstable& candidate) {
                    return candidate == sst;
                };
                auto rewritten = co_await cf.get_compaction_manager().perform_component_rewrite(
                        cf.compaction_group_view_for_sstable(sst), tasks::make_empty_task_info(),
                        filter, sstables::component_type::Statistics, modifier,
                        sstables::update_sstable_id::no);
                BOOST_REQUIRE_EQUAL(rewritten.size(), 1);
                auto new_sst = rewritten.at(sst);

                // Reload the rewritten sstable from disk. This re-parses
                // Statistics.db, which must be decoded consistently with the
                // sstable's scylla_metadata. Before the fix this throws.
                auto reloaded = cf.get_sstables_manager().make_sstable(
                        cf.schema(), cf.get_table_storage(), new_sst->generation(),
                        new_sst->state(), new_sst->get_version());
                co_await reloaded->load(cf.schema()->get_sharder());
                BOOST_REQUIRE_EQUAL(reloaded->get_stats_metadata().repaired_at,
                        new_sst->get_stats_metadata().repaired_at);
            }
        }).get();

        // Sanity check.
        require_rows(env, "select * from ks.t",
                {{utf8_type->decompose(sstring("pk0")), utf8_type->decompose(sstring("v0"))}});
    }, cfg, {}, cql_test_init_configurables{ *ext });
}

// sstable written in the clear, encryption enabled afterwards.
SEASTAR_TEST_CASE(test_statistics_rewrite_after_enabling_encryption) {
    tmpdir tmp;
    auto keyfile = tmp.path() / "secret_key";
    co_await test_statistics_rewrite_encryption_mismatch(tmp, {}, local_key_options(keyfile));
}

// sstable written encrypted, encryption disabled afterwards.
SEASTAR_TEST_CASE(test_statistics_rewrite_after_disabling_encryption) {
    tmpdir tmp;
    auto keyfile = tmp.path() / "secret_key";
    co_await test_statistics_rewrite_encryption_mismatch(tmp, local_key_options(keyfile), "'key_provider': 'none'");
}

// sstable written encrypted, encryption key changed afterwards.
SEASTAR_TEST_CASE(test_statistics_rewrite_after_changing_encryption_key) {
    tmpdir tmp;
    auto keyfile1 = tmp.path() / "secret_key1";
    auto keyfile2 = tmp.path() / "secret_key2";
    co_await test_statistics_rewrite_encryption_mismatch(tmp, local_key_options(keyfile1), local_key_options(keyfile2));
}

static future<> create_key_file(const fs::path& path, const std::vector<key_info>& key_types) {
    std::ostringstream ss;

    for (auto& info : key_types) {
        symmetric_key k(info);
        ss << info.alg << ":" << info.len << ":" << base64_encode(k.key()) << std::endl;
    }

    auto s = ss.str();
    co_await seastar::recursive_touch_directory(fs::path(path).remove_filename().string());
    co_await write_text_file_fully(path.string(), s);
}

static future<> do_test_replicated_provider(unsigned n_tables, unsigned n_restarts, const std::string& extra = {}, test_hook hook = {}) {
    tmpdir tmp;
    auto keyfile = tmp.path() / "secret_key";
    auto sysdir = tmp.path() / "system_keys";
    auto syskey = sysdir / "system_key";
    auto yaml = fmt::format("system_key_directory: {}", sysdir.string());

    co_await create_key_file(syskey, { { "AES/CBC/PKCSPadding", 256 }});

    BOOST_REQUIRE(fs::exists(syskey));;

    test_provider_args args{
        .tmp = tmp,
        .options = fmt::format("'key_provider': 'ReplicatedKeyProviderFactory', 'system_key_file': 'system_key', 'secret_key_file': '{}','cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128{}", keyfile.string(), extra),
        .extra_yaml = yaml,
        .n_tables = n_tables, 
        .n_restarts = n_restarts, 
        .explicit_provider = {},
        .after_create_table = hook
    };

    co_await test_provider(args);

    BOOST_REQUIRE(fs::exists(tmp.path()));
}

SEASTAR_TEST_CASE(test_replicated_provider) {
    co_await do_test_replicated_provider(1, 1);
}

SEASTAR_TEST_CASE(test_replicated_provider_many_tables) {
    co_await do_test_replicated_provider(100, 5);
}

static const timeout_config rkp_db_timeout_config {
    5s, 5s, 5s, 5s, 5s, 5s, 5s,
};

static service::query_state& rkp_db_query_state() {
    static thread_local service::client_state cs(service::client_state::internal_tag{}, rkp_db_timeout_config);
    static thread_local service::query_state qs(cs, empty_service_permit());
    return qs;
}

SEASTAR_TEST_CASE(test_replicated_provider_shutdown_failure) {
    co_await do_test_replicated_provider(1, 1, ", 'DEBUG': 'nocache,novalidate'", [](cql_test_env& env) {
        /**
         * Try to remove all keys in replicated table. Note: we can't use truncate because we 
         * are not running any proper remotes.
        */
        auto res = env.local_qp().execute_internal("select * from system_replicated_keys.encrypted_keys", 
            db::consistency_level::ONE, rkp_db_query_state(), {}, cql3::query_processor::cache_internal::no
            ).get();
        for (auto& row : (*res)) {
            auto key_file = row.get_as<sstring>("key_file");
            auto cipher = row.get_as<sstring>("cipher");
            auto strength = row.get_as<int32_t>("strength");
            auto uuid = row.get_as<utils::UUID>("key_id");

            env.local_qp().execute_internal("delete from system_replicated_keys.encrypted_keys where key_file=? AND cipher=? AND strength=? AND key_id=?", 
                db::consistency_level::ONE, rkp_db_query_state(), 
                { key_file, cipher, strength, uuid }, 
                cql3::query_processor::cache_internal::no
            ).get();
        }
    });
}

static std::string get_var_or_default(const char* var, std::string_view def, bool* set) {
    const char* val = std::getenv(var);
    if (val == nullptr) {
        *set = false;
        return std::string(def);
    }
    *set = true;
    return val;
}

static std::string get_var_or_default(const char* var, std::string_view def) {
    bool dummy;
    return get_var_or_default(var, def, &dummy);
}

static bool check_run_test(const char* var, bool defval = false) {
    auto do_test = get_var_or_default(var, std::to_string(defval));

    if (!strcasecmp(do_test.data(), "0") || !strcasecmp(do_test.data(), "false")) {
        BOOST_TEST_MESSAGE(fmt::format("Skipping test. Set {}=1 to run", var));
        return false;
    }
    return true;
}

static auto check_run_test_decorator(const char* var, bool def = false) {
    return boost::unit_test::precondition(std::bind(&check_run_test, var, def));
}

#ifdef HAVE_KMIP

struct kmip_test_info {
    std::string host;
    std::string cert;
    std::string key;
    std::string ca;
    std::string prio;
};

static future<> kmip_test_helper(const std::function<future<>(const kmip_test_info&, const tmpdir&)>& f) {
    tmpdir tmp;
    bool host_set = false;

    // Preserve tmpdir on exception.
    // The directory contains PyKMIP server logs that may help diagnose test failures.
    // Allow the user to disable this with an env var (e.g., for local debugging).
    auto preserve_tmpdir = get_var_or_default("SCYLLA_TEST_PRESERVE_TMP_ON_EXCEPTION", "true");
    if (preserve_tmpdir == "1" || strcasecmp(preserve_tmpdir.data(), "true") == 0) {
        tmp.preserve_on_exception(true);
    }

    static const char* def_resourcedir = "./test/resource/certs";
    const char* resourcedir = std::getenv("KMIP_RESOURCE_DIR");
    if (resourcedir == nullptr) {
        resourcedir = def_resourcedir;
    } 

    kmip_test_info info {
        .host = get_var_or_default("KMIP_HOST", "127.0.0.1", &host_set),
        .cert = get_var_or_default("KMIP_CERT", fmt::format("{}/scylla.pem", resourcedir)),
        .key = get_var_or_default("KMIP_KEY", fmt::format("{}/scylla.pem", resourcedir)),
        .ca = get_var_or_default("KMIP_CA", fmt::format("{}/cacert.pem", resourcedir)),
        .prio = get_var_or_default("KMIP_PRIO", "SECURE128:+RSA:-VERS-TLS1.0:-ECDHE-ECDSA")
    };

    // note: default kmip port = 5696;

    if (!host_set) {
        // Note: we set `enable_tls_client_auth=False` - client cert is still validated, 
        // but we have note generated certs with "extended usage client OID", which 
        // pykmip will check for if this is true.
        auto cfg = fmt::format(R"foo(
[server]
hostname=127.0.0.1
port=1
certificate_path={}
key_path={}
ca_path={}
auth_suite=TLS1.2
policy_path={}
enable_tls_client_auth=False
logging_level=DEBUG
database_path=:memory:
        )foo", info.cert, info.key, info.ca, tmp.path().string());

        auto cfgfile = fmt::format("{}/pykmip.conf", tmp.path().string());
        auto log = fmt::format("{}/pykmip.log", tmp.path().string());

        {
            std::ofstream of(cfgfile);
            of << cfg;
        }

        auto pyexec = tests::proc::find_file_in_path("python");

        promise<int> port_promise;
        auto port_future = port_promise.get_future();

        auto python = co_await tests::proc::process_fixture::create(pyexec, 
            { // args
                pyexec.string(),
                "test/pylib/kmip_wrapper.py",
                "-l", log,
                "-f", cfgfile,
                "-v", "DEBUG",
            },
            { // env
                fmt::format("TMPDIR={}", tmp.path().string()),
                // kmip_wrapper.py's dependencies (pykmip, sqlalchemy, ...) may not live
                // in the interpreter's default site-packages, so PATH and PYTHONPATH
                // must be forwarded from the parent process for it to find them and
                // for the "python" interpreter itself to be locatable.
                fmt::format("PATH={}", tests::getenv_or_default("PATH")),
                fmt::format("PYTHONPATH={}", tests::getenv_or_default("PYTHONPATH")),
            },
            // stdout handler
            [port_promise = std::move(port_promise), b = false](std::string_view line) mutable -> future<consumption_result<char>> {
                static std::regex port_ex("Listening on (\\d+)");

                std::cout << line << std::endl;
                std::match_results<typename std::string_view::const_iterator> m;
                if (!b && std::regex_match(line.begin(), line.end(), m, port_ex)) {
                    port_promise.set_value(std::stoi(m[1].str()));
                    BOOST_TEST_MESSAGE("Matched PyKMIP port: " + m[1].str());
                    b = true;
                }
                co_return continue_consuming{};
            },
            // stderr handler
            tests::proc::process_fixture::create_copy_handler(std::cerr)
        );

        std::exception_ptr ep;

        try {
            // arbitrary timeout of 20s for the server to make some output. Very generous.
            auto port = co_await with_timeout(std::chrono::steady_clock::now() + 20s, std::move(port_future));

            if (port <= 0) {
                throw std::runtime_error("Invalid port");
            }

            tls::credentials_builder b;
            co_await b.set_x509_trust_file(info.ca, seastar::tls::x509_crt_format::PEM);
            co_await b.set_x509_key_file(info.cert, info.key, seastar::tls::x509_crt_format::PEM);
            auto certs = b.build_certificate_credentials();

            // wait for port.
            for (;;) {
                try {
                    // TODO: seastar does not have a connect with timeout. That would be helpful here. But alas...
                    auto c = co_await seastar::tls::connect(certs, socket_address(net::inet_address("127.0.0.1"), port));
                    BOOST_TEST_MESSAGE("PyKMIP server up and available"); // debug print. Why not.
                    co_await tls::check_session_is_resumed(c); // forces handshake. Make python ssl happy.
                    c.shutdown_output();
                    break;
                } catch (...) {
                }
                co_await sleep(100ms);
            }

            info.host = fmt::format("127.0.0.1:{}", port);

            co_await f(info, tmp);

        } catch (timed_out_error&) {
            ep = std::make_exception_ptr(std::runtime_error("Could not start pykmip"));
        } catch (...) {
            ep = std::current_exception();
        }

        BOOST_TEST_MESSAGE("Stopping PyKMIP server"); // debug print. Why not.

        python.terminate();
        co_await python.wait();

        if (ep) {
            std::rethrow_exception(ep);
        }
    } else {
        co_await f(info, tmp);
    }
}

SEASTAR_TEST_CASE(test_kmip_provider, *check_run_test_decorator("ENABLE_KMIP_TEST", true)) {
    co_await kmip_test_helper([](const kmip_test_info& info, const tmpdir& tmp) -> future<> {
        auto yaml = fmt::format(R"foo(
            kmip_hosts:
                kmip_test:
                    hosts: {0}
                    certificate: {1}
                    keyfile: {2}
                    truststore: {3}
                    priority_string: {4}
                    )foo"
            , info.host, info.cert, info.key, info.ca, info.prio
        );
        co_await test_provider("'key_provider': 'KmipKeyProviderFactory', 'kmip_host': 'kmip_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
    });
}

SEASTAR_TEST_CASE(test_kmip_provider_multiple_hosts, *check_run_test_decorator("ENABLE_KMIP_TEST", true)) {
    /**
     * Tests for #3251. KMIP connector ends up in endless loop if using more than one
     * fallover host. This is only in initial connection (in real life only in initial connection verification).
     * 
     * We don't have access to more than one KMIP server for testing (at a time).
     * Pretend to have failover by using a local proxy.
    */
    co_await kmip_test_helper([](const kmip_test_info& info, const tmpdir& tmp) -> future<> {
        fake_proxy proxy("kmip://" + info.host);

        auto host2 = boost::lexical_cast<std::string>(proxy.address());

        auto yaml = fmt::format(R"foo(
            kmip_hosts:
                kmip_test:
                    hosts: {0}, {5}
                    certificate: {1}
                    keyfile: {2}
                    truststore: {3}
                    priority_string: {4}
                    )foo"
            , info.host, info.cert, info.key, info.ca, info.prio, host2
        );

        std::exception_ptr ex;

        try {
            co_await test_provider("'key_provider': 'KmipKeyProviderFactory', 'kmip_host': 'kmip_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
        } catch (...) {
            ex = std::current_exception();    
        }

        co_await proxy.stop();

        if (ex) {
            std::rethrow_exception(ex);
        }
    });
}

SEASTAR_TEST_CASE(test_commitlog_kmip_encryption_with_slow_key_resolve, *check_run_test_decorator("ENABLE_KMIP_TEST")) {
    co_await kmip_test_helper([](const kmip_test_info& info, const tmpdir& tmp) -> future<> {
        auto yaml = fmt::format(R"foo(
            kmip_hosts:
                kmip_test:
                    hosts: {0}
                    certificate: {1}
                    keyfile: {2}
                    truststore: {3}
                    priority_string: {4}
                    )foo"
            , info.host, info.cert, info.key, info.ca, info.prio
        );
        co_await test_encrypted_commitlog(tmp, { { "key_provider", "KmipKeyProviderFactory" }, { "kmip_host", "kmip_test" } }, yaml);
    });
}

SEASTAR_TEST_CASE(test_kmip_network_error, *check_run_test_decorator("ENABLE_KMIP_TEST")) {
    co_await kmip_test_helper([](const kmip_test_info& info, const tmpdir& tmp) -> future<> {
        // fake an URI here. 
        co_await network_error_test_helper(tmp, "kmip://" + info.host, [&](const auto& proxy) {
            auto yaml = fmt::format(R"foo(
                kmip_hosts:
                    kmip_test:
                        hosts: {0}
                        certificate: {1}
                        keyfile: {2}
                        truststore: {3}
                        priority_string: {4}
                        key_cache_expiry: 1ms
                        )foo"
                , proxy.address(), info.cert, info.key, info.ca, info.prio
            );
            return std::make_tuple(scopts_map({ { "key_provider", "KmipKeyProviderFactory" }, { "kmip_host", "kmip_test" } }), yaml);
        });
    });
}

SEASTAR_TEST_CASE(test_kmip_provider_broken_config_on_restart, *check_run_test_decorator("ENABLE_KMIP_TEST", true)) {
    co_await kmip_test_helper([](const kmip_test_info& info, const tmpdir& tmp) -> future<> {
        auto yaml = fmt::format(R"foo(
            kmip_hosts:
                kmip_test:
                    hosts: {0}
                    certificate: {1}
                    keyfile: {2}
                    truststore: {3}
                    priority_string: {4}
                    )foo"
            , info.host, info.cert, info.key, info.ca, info.prio
        );

        bool past_create = false;

        test_provider_args args{
            .tmp = tmp,
            .options = "'key_provider': 'KmipKeyProviderFactory', 'kmip_host': 'kmip_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128",
            .extra_yaml = yaml,
            .n_tables = 1, 
            .n_restarts = 1, 
            .explicit_provider = {},
        };

        // After tables are created, and data inserted, remove EAR config
        // for the restart. This should cause us to fail creating the 
        // tables from schema tables, since the extension will throw.
        args.after_insert = [&](cql_test_env&) {
            past_create = true;
            args.extra_yaml = {};
        };

        BOOST_REQUIRE_THROW(
            co_await test_provider(args);
            , std::exception
        );

        BOOST_REQUIRE(past_create);
    });
}


SEASTAR_TEST_CASE(test_kmip_provider_broken_sstables_on_restart, *check_run_test_decorator("ENABLE_KMIP_TEST", true)) {
    co_await kmip_test_helper([](const kmip_test_info& info, const tmpdir& tmp) -> future<> {
        auto yaml = fmt::format(R"foo(
            kmip_hosts:
                kmip_test:
                    hosts: {0}
                    certificate: {1}
                    keyfile: {2}
                    truststore: {3}
                    priority_string: {4}
                    )foo"
            , info.host, info.cert, info.key, info.ca, info.prio
        );

        bool past_create = false;
        bool past_second_start = false;

        test_provider_args args{
            .tmp = tmp,
            .options = "'key_provider': 'KmipKeyProviderFactory', 'kmip_host': 'kmip_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128",
            .extra_yaml = yaml,
            .n_tables = 1, 
            .n_restarts = 1, 
            .explicit_provider = {},
        };

        // After data is inserted, flush all shards and alter the table
        // to no longer use EAR, then remove EAR config. This will result
        // in a schema that loads fine, but accessing the sstables will
        // throw.
        args.after_insert = [&](cql_test_env& env) {
            try {
                env.db().invoke_on_all([](replica::database& db) {
                    auto& cf = db.find_column_family("ks", "t0");
                    return cf.flush();
                }).get();
                env.execute_cql(fmt::format("alter table ks.t0 WITH scylla_encryption_options={{'key_provider': 'none'}}")).get();
            } catch (...) {
                testlog.error("Unexpected exception {}", std::current_exception());
                throw;
            }
            past_create = true;
            args.extra_yaml = {};
            args.options = {};
        };
        // If we get here, startup of second run was successful.
        args.before_verify = [&](cql_test_env& env) {
            past_second_start = true;
        };

        BOOST_REQUIRE_THROW(
            co_await test_provider(args);
            , std::exception
        );

        BOOST_REQUIRE(past_create);
        // We'd really want to be past this here, since "only" the sstables
        // on disk should mention unresolvable EAR stuff here. But scylla will
        // scan sstables on startup, and thus fail already there.
        // TODO: move and upload sstables?
        BOOST_REQUIRE(!past_second_start);
    });
}

SEASTAR_TEST_CASE(test_kmip_key_cache_metrics, *check_run_test_decorator("ENABLE_KMIP_TEST", true)) {
    co_await kmip_test_helper([](const kmip_test_info& info, const tmpdir& tmp) -> future<> {
        auto yaml = fmt::format(R"foo(
            kmip_hosts:
                kmip_test:
                    hosts: {0}
                    certificate: {1}
                    keyfile: {2}
                    truststore: {3}
                    priority_string: {4}
                    )foo"
            , info.host, info.cert, info.key, info.ca, info.prio
        );
        co_await test_key_cache_metrics("'key_provider': 'KmipKeyProviderFactory', 'kmip_host': 'kmip_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
    });
}

#endif // HAVE_KMIP

std::string make_aws_host(std::string_view aws_region, std::string_view service);

// Runs the test with the provider of the keys of data that isn't in sstables.
static future<> with_data_key_provider(const tmpdir& tmp, const std::string& yaml, noncopyable_function<void(cql_test_env&, db::data_key_provider&)> func) {
    auto ext = std::make_shared<db::extensions>();
    auto cfg = seastar::make_shared<db::config>(ext);
    cfg->data_file_directories({tmp.path().string()});
    {
        boost::program_options::options_description desc;
        boost::program_options::options_description_easy_init init(&desc);
        configurable::append_all(*cfg, init);
    }
    cfg->read_from_yaml(yaml);
    co_await do_with_cql_env_thread([&] (cql_test_env& env) {
        func(env, *ext->get_data_key_provider());
    }, cfg, {}, cql_test_init_configurables{ *ext });
}

static schema_ptr make_table(cql_test_env& env, std::string_view name, std::string_view options) {
    env.execute_cql(fmt::format("CREATE TABLE {} (p int PRIMARY KEY){}", name,
            options.empty() ? "" : fmt::format(" WITH scylla_encryption_options = {{{}}}", options))).get();
    return env.local_db().find_schema("ks", sstring(name));
}

static noncopyable_function<future<std::vector<schema_ptr>>()> known_schemas(std::vector<schema_ptr> schemas = {}) {
    return [schemas = std::move(schemas)] { return make_ready_future<std::vector<schema_ptr>>(schemas); };
}

// Check that the key of a table can be found again from what is stored with the
// data, and that reading never creates or changes a key file, whatever the data
// says.
SEASTAR_TEST_CASE(test_data_key_local_file) {
    tmpdir tmp;
    const auto key_file = (tmp.path() / "key").string();
    co_await with_data_key_provider(tmp, "", [&] (cql_test_env& env, db::data_key_provider& keys) {
        BOOST_REQUIRE(!keys.key_for_write(*make_table(env, "plain", "")).get());
        BOOST_REQUIRE(!keys.key_for_write(*make_table(env, "none", "'key_provider': 'none'")).get());

        const auto s = make_table(env, "encrypted", fmt::format("'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{}'", key_file));
        const auto key = keys.key_for_write(*s).get().value();
        BOOST_REQUIRE_EQUAL(key.key.size(), 128 / 8);
        BOOST_REQUIRE(!key.id);
        BOOST_REQUIRE(keys.key_for_read(key.options, key.id, known_schemas()).get() == key.key);

        auto check_fails = [&] (std::map<sstring, sstring> options, const std::string& path) {
            const auto existed = fs::exists(path);
            options["secret_key_file"] = path;
            BOOST_REQUIRE_THROW(keys.key_for_read(options, std::nullopt, known_schemas()).get(), std::exception);
            BOOST_REQUIRE_EQUAL(fs::exists(path), existed);
            BOOST_REQUIRE(!fs::exists(path + ".tmp"));
        };
        check_fails(key.options, (tmp.path() / "missing").string());
        check_fails(key.options, (tmp.path() / "missing_directory" / "key").string());
        BOOST_REQUIRE(!fs::exists(tmp.path() / "missing_directory"));
        // A file without such a key, one which is too large, and a directory.
        const auto before = read_text_file_fully(key_file).get();
        auto other_algorithm = key.options;
        other_algorithm["secret_key_strength"] = "256";
        check_fails(other_algorithm, key_file);
        const auto after = read_text_file_fully(key_file).get();
        BOOST_REQUIRE(before == after);
        const auto large = (tmp.path() / "large").string();
        write_text_file_fully(large, std::string(100'000, 'x')).get();
        check_fails(key.options, large);
        check_fails(key.options, tmp.path().string());
        // Writing a key to a file that was missing when it was read still works.
        const auto missing = (tmp.path() / "missing").string();
        const auto s2 = make_table(env, "encrypted2", fmt::format("'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{}'", missing));
        const auto key2 = keys.key_for_write(*s2).get().value();
        BOOST_REQUIRE(keys.key_for_read(key2.options, key2.id, known_schemas()).get() == key2.key);

        // If the file is missing, the administrator can copy it, so trying again
        // may help, but only if this table ever had this file.
        const auto lost = make_table(env, "lost", fmt::format("'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{}', "
                "'secret_key_strength': '256'", key_file));
        auto lost_options = keys.key_for_write(*lost).get().value().options;
        write_text_file_fully(key_file + "2", std::string(before.get(), before.size())).get();
        lost_options["secret_key_file"] = key_file + "2";
        BOOST_REQUIRE_THROW(keys.key_for_read(lost_options, std::nullopt, known_schemas()).get(), db::data_key_unusable);
        const auto lost2 = schema_builder(s).add_extension("scylla_encryption_options",
                env.local_db().extensions().schema_extensions().at("scylla_encryption_options")(lost_options)).build();
        BOOST_REQUIRE_THROW(keys.key_for_read(lost_options, std::nullopt, known_schemas({s, lost2})).get(), encryption::configuration_error);
        // The file is read again, although it was already read.
        const auto with_key = read_text_file_fully(key_file).get();
        write_text_file_fully(key_file + "2", std::string(with_key.get(), with_key.size())).get();
        BOOST_REQUIRE(keys.key_for_read(lost_options, std::nullopt, known_schemas()).get() == keys.key_for_write(*lost).get().value().key);

        // An option that doesn't make sense is a permanent error.
        auto options = key.options;
        options["secret_key_strength"] = "x";
        BOOST_REQUIRE_THROW(keys.key_for_read(options, std::nullopt, known_schemas()).get(), db::data_key_unusable);
    });
}

// The same for the replicated provider. It has the keys in a table, and if it
// can't use the table, it uses a key in a local file. The ID says which.
SEASTAR_TEST_CASE(test_data_key_replicated) {
    tmpdir tmp;
    const auto system_keys = tmp.path() / "system_keys";
    const auto local_file = tmp.path() / "local" / "key";
    co_await with_data_key_provider(tmp, fmt::format("system_key_directory: {}", system_keys.string()), [&] (cql_test_env& env, db::data_key_provider& keys) {
        auto system_key = make_shared<symmetric_key>(key_info{"AES/CBC/PKCS5Padding", 128});
        fs::create_directories(system_keys);
        write_text_file_fully((system_keys / "system_key").string(), fmt::format("AES/CBC/PKCS5Padding:128:{}", base64_encode(system_key->key()))).get();

        // The provider's format: a version, a UUID, and the MD5 of the UUID.
        auto make_id = [] (const utils::UUID& uuid) {
            const auto u = uuid.serialize();
            return bytes(size_t(1), int8_t(0)) + u + calculate_md5(u);
        };
        const std::map<sstring, sstring> options{
                {"key_provider", "ReplicatedKeyProviderFactory"}, {"secret_key_file", local_file.string()}, {"secret_key_strength", "128"}};
        auto check_unusable = [&] (const std::optional<bytes>& id) {
            BOOST_REQUIRE_THROW(keys.key_for_read(options, id, known_schemas()).get(), db::data_key_unusable);
            BOOST_REQUIRE(!fs::exists(local_file.parent_path()));
        };
        auto check_all_unusable = [&] {
            // The ID of the local key, when there is no such key.
            check_unusable(make_id(utils::UUID(0, 0)));
            check_unusable(make_id(utils::UUID_gen::get_time_UUID()));
            check_unusable(make_id(utils::make_random_uuid()));
            auto wrong = make_id(utils::UUID_gen::get_time_UUID());
            wrong[20] ^= 1;
            check_unusable(wrong);
            check_unusable(bytes(size_t(1), int8_t(0)));
            check_unusable(bytes());
            check_unusable(std::nullopt);
        };
        auto count_keys = [&] { return env.execute_cql("SELECT key_id FROM system_replicated_keys.encrypted_keys").get(); };
        check_all_unusable();
        assert_that(count_keys()).is_rows().is_empty();

        const auto s = make_table(env, "encrypted", fmt::format("'key_provider': 'ReplicatedKeyProviderFactory', 'secret_key_file': '{}'", local_file.string()));
        const auto key = keys.key_for_write(*s).get().value();
        BOOST_REQUIRE(key.id);
        assert_that(count_keys()).is_rows().with_size(1);
        BOOST_REQUIRE(keys.key_for_read(key.options, key.id, known_schemas()).get() == key.key);
        check_all_unusable();
        assert_that(count_keys()).is_rows().with_size(1);
    });
}

#ifdef HAVE_KMIP
// Check that the key of a table can be found again in a KMIP server, and that
// an ID that was damaged is refused, and never causes a read outside of it.
SEASTAR_TEST_CASE(test_data_key_kmip, *check_run_test_decorator("ENABLE_KMIP_TEST", true)) {
    co_await kmip_test_helper([] (const kmip_test_info& info, const tmpdir& tmp) -> future<> {
        const auto yaml = fmt::format(R"foo(
            kmip_hosts:
                kmip_test:
                    hosts: {}
                    certificate: {}
                    keyfile: {}
                    truststore: {}
                    priority_string: {}
                    )foo", info.host, info.cert, info.key, info.ca, info.prio);
        co_await with_data_key_provider(tmp, yaml, [] (cql_test_env& env, db::data_key_provider& keys) {
            const auto s = make_table(env, "encrypted", "'key_provider': 'KmipKeyProviderFactory', 'kmip_host': 'kmip_test', "
                    "'cipher_algorithm': 'AES/CBC/PKCS5Padding', 'secret_key_strength': 128");
            const auto key = keys.key_for_write(*s).get().value();
            BOOST_REQUIRE(key.id);
            BOOST_REQUIRE(keys.key_for_read(key.options, key.id, known_schemas({s})).get() == key.key);
            // The last byte is the size of the padding.
            for (const auto& id : {bytes(), bytes(1, int8_t(0x80)), bytes(1, int8_t(0)), bytes(3, int8_t(4)), bytes(200, int8_t(-1))}) {
                BOOST_REQUIRE_THROW(keys.key_for_read(key.options, id, known_schemas({s})).get(), db::data_key_unusable);
            }
        });
    });
}
#endif

// Check what is used to compare the keys that each node has in a file of its own.
// Like the previous test, this should never create a file.
SEASTAR_TEST_CASE(test_local_key) {
    tmpdir tmp;
    auto path = [&] (const char* name) { return (tmp.path() / name).string(); };
    using options = std::map<sstring, sstring>;
    const auto yaml = fmt::format(R"foo(
        user_info_encryption:
            enabled: true
            key_provider: LocalFileSystemKeyProviderFactory
            secret_key_file: {}
    )foo", path("global"));
    co_await with_data_key_provider(tmp, yaml, [&] (cql_test_env& env, db::data_key_provider& keys) {
        // The key of user_info_encryption. Each node has its own options.
        const auto global = make_table(env, "global", "");
        BOOST_REQUIRE(keys.local_key_options(*global) == options());
        const auto global_key = keys.key_for_write(*global).get().value().key;
        BOOST_REQUIRE(keys.existing_local_key({}).get() == global_key);

        const auto own = make_table(env, "own", fmt::format("'secret_key_file': '{}'", path("own")));
        const auto own_options = keys.local_key_options(*own);
        BOOST_REQUIRE(own_options && !own_options->empty());
        const auto key = keys.existing_local_key(*own_options).get();
        BOOST_REQUIRE(key && key == keys.key_for_write(*own).get().value().key);
        BOOST_REQUIRE(key != global_key);

        auto missing = *own_options;
        missing["secret_key_file"] = path("missing");
        BOOST_REQUIRE(!keys.existing_local_key(missing).get());
        BOOST_REQUIRE(!fs::exists(path("missing")));
        // Other providers are never used.
        BOOST_REQUIRE(!keys.existing_local_key({{"key_provider", "KmsKeyProviderFactory"}, {"kms_host", "kms1"}}).get());
        BOOST_REQUIRE(!keys.existing_local_key({{"key_provider", "none"}}).get());
    });
    co_await with_data_key_provider(tmp, "", [&] (cql_test_env& env, db::data_key_provider& keys) {
        // Another node may have user_info_encryption.
        BOOST_REQUIRE(keys.local_key_options(*make_table(env, "plain", "")) == options());
        BOOST_REQUIRE(!keys.existing_local_key({}).get());
    });
}

// The options and the ID of a key can name a server and credentials. Check that
// if they come with the data, they are used only if
// scylla.yaml or the schema of the table also have them. Nothing listens on
// these ports, so the trusted ones fail with another error.
SEASTAR_TEST_CASE(test_data_key_untrusted_server) {
    tmpdir tmp;
    const std::string yaml = R"foo(
        gcp_hosts:
            gcp1:
                gcp_project_id: project
                gcp_location: global
                gcp_credentials_file: /nonexistent
                endpoint: http://127.0.0.1:1
        azure_hosts:
            azure1:
                azure_tenant_id: tenant
                azure_client_id: client
                azure_client_secret: secret
                azure_authority_host: http://127.0.0.1:1
        kms_hosts:
            kms1:
                endpoint: http://127.0.0.1:1
                aws_access_key_id: id
                aws_secret_access_key: secret
                aws_region: us-east-1
    )foo";
    co_await with_data_key_provider(tmp, yaml, [&] (cql_test_env& env, db::data_key_provider& keys) {
        auto is_used = [&] (const std::map<sstring, sstring>& options, std::string_view id, std::vector<schema_ptr> schemas = {}) {
            try {
                keys.key_for_read(options, to_bytes(id), known_schemas(std::move(schemas))).get();
            } catch (const db::data_key_unusable& e) {
                const auto refused = std::string_view(e.what()).contains("this is not used");
                testlog.info("{} {}: {}", options, id, e.what());
                return !refused;
            } catch (...) {
                testlog.info("{} {}: {}", options, id, std::current_exception());
            }
            return true;
        };
        // CREATE TABLE would try to use the servers.
        auto schema_with = [&] (const std::map<sstring, sstring>& options) {
            return schema_builder(this_smp_shard_count(), "ks", "cf")
                    .with_column("p", int32_type, column_kind::partition_key)
                    .add_extension("scylla_encryption_options", env.local_db().extensions().schema_extensions().at("scylla_encryption_options")(options))
                    .build();
        };
        const std::map<sstring, sstring> gcp{{"key_provider", "GcpKeyProviderFactory"}, {"gcp_host", "gcp1"}};
        BOOST_REQUIRE(is_used(gcp, "ring/key:abcd"));
        for (const auto* name : {"gcp_iam_endpoint_override", "gcp_impersonate_service_account", "gcp_credentials_file", "something_new"}) {
            auto options = gcp;
            options[name] = "http://127.0.0.1:2";
            BOOST_REQUIRE(!is_used(options, "ring/key:abcd"));
            BOOST_REQUIRE(!is_used(options, "ring/key:abcd", {schema_with(gcp)}));
            BOOST_REQUIRE(is_used(options, "ring/key:abcd", {schema_with(gcp), schema_with(options)}));
        }
        const std::map<sstring, sstring> kms{{"key_provider", "KmsKeyProviderFactory"}, {"kms_host", "kms1"}};
        BOOST_REQUIRE(is_used(kms, "12345678-1234-1234-1234-123456789012:abcd"));
        auto options = kms;
        options["aws_assume_role_arn"] = "arn:aws:iam::123456789012:role/other";
        BOOST_REQUIRE(!is_used(options, "12345678-1234-1234-1234-123456789012:abcd"));

        const std::map<sstring, sstring> azure{{"key_provider", "AzureKeyProviderFactory"}, {"azure_host", "azure1"}};
        options = azure;
        options["master_key"] = "http://127.0.0.1:1/key";
        const auto azure_schema = schema_with(options);
        BOOST_REQUIRE(!is_used(azure, "http://127.0.0.1:1/key/1:abcd"));
        BOOST_REQUIRE(is_used(azure, "http://127.0.0.1:1/key/1:abcd", {azure_schema}));
        BOOST_REQUIRE(is_used(azure, "vault-name/key/1:abcd"));
        for (const auto* id : {"http://127.0.0.1:2/key/1:abcd", "https://127.0.0.1:1/key/1:abcd", "http://127.0.0.1:11/key/1:abcd", "127.0.0.1:2/key/1:abcd",
                               "http://127.0.0.1:1@127.0.0.1:2/key/1:abcd", "http://", ""}) {
            BOOST_REQUIRE(!is_used(azure, id, {azure_schema}));
        }
        // An option of the data itself can't make its server trusted.
        options = azure;
        options["master_key"] = "http://127.0.0.1:2/key";
        BOOST_REQUIRE(!is_used(options, "http://127.0.0.1:2/key/1:abcd", {azure_schema}));
    });
}

BOOST_AUTO_TEST_SUITE(aws_kms, *seastar::testing::async_fixture<aws_kms_fixture>())

SEASTAR_FIXTURE_TEST_CASE(test_kms_provider, local_aws_kms_wrapper, *check_run_test_decorator("ENABLE_KMS_TEST", true)) {
    tmpdir tmp;
    /**
     * Note: NOT including any auth stuff here. The provider will pick up AWS credentials
     * from ~/.aws/credentials
     */
    auto yaml = fmt::format(R"foo(
        kms_hosts:
            kms_test:
                master_key: {0}
                aws_region: {1}
                aws_profile: {2}
                endpoint: '{3}'
                )foo"
        , kms_key_alias, kms_aws_region, kms_aws_profile, endpoint
    );

    co_await test_provider("'key_provider': 'KmsKeyProviderFactory', 'kms_host': 'kms_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
}

SEASTAR_FIXTURE_TEST_CASE(test_kms_provider_with_master_key_in_cf, local_aws_kms_wrapper, *check_run_test_decorator("ENABLE_KMS_TEST", true)) {
    tmpdir tmp;
    /**
     * Note: NOT including any auth stuff here. The provider will pick up AWS credentials
     * from ~/.aws/credentials
     */
    auto yaml = fmt::format(R"foo(
        kms_hosts:
            kms_test:
                aws_region: {1}
                aws_profile: {2}
                endpoint: '{3}'
                )foo"
        , kms_key_alias, kms_aws_region, kms_aws_profile, endpoint
    );

    // should fail
    try {
        try {
            co_await test_provider("'key_provider': 'KmsKeyProviderFactory', 'kms_host': 'kms_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', "
                                   "'secret_key_strength': 128",
                    tmp, yaml);
        } catch (std::nested_exception& ex) {
            std::rethrow_if_nested(ex);
        }
        BOOST_FAIL("Required an exception to be re-thrown");
    } catch (encryption::configuration_error&) {
        // EXPECTED
    } catch (...) {
        BOOST_FAIL(format("Unexpected exception: {}", std::current_exception()));
    }

    // should be ok
    co_await test_provider(fmt::format("'key_provider': 'KmsKeyProviderFactory', 'kms_host': 'kms_test', 'master_key': '{}', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", kms_key_alias)
        , tmp, yaml
        );
}

SEASTAR_FIXTURE_TEST_CASE(test_kms_provider_with_broken_algo, local_aws_kms_wrapper, *check_run_test_decorator("ENABLE_KMS_TEST", true)) {
    tmpdir tmp;
    /**
     * Note: NOT including any auth stuff here. The provider will pick up AWS credentials
     * from ~/.aws/credentials
     */
    auto yaml = fmt::format(R"foo(
        kms_hosts:
            kms_test:
                master_key: {0}
                aws_region: {1}
                aws_profile: {2}
                endpoint: '{3}'
                )foo"
        , kms_key_alias, kms_aws_region, kms_aws_profile, endpoint
    );

    try {
        co_await test_provider("'key_provider': 'KmsKeyProviderFactory', 'kms_host': 'kms_test', 'cipher_algorithm':'', 'secret_key_strength': 128", tmp, yaml);
        BOOST_FAIL("should not reach");
    } catch (exceptions::configuration_exception&) {
        // ok
    }
}

SEASTAR_FIXTURE_TEST_CASE(test_commitlog_kms_encryption_with_slow_key_resolve, local_aws_kms_wrapper, *check_run_test_decorator("ENABLE_KMS_TEST", true)) {
    tmpdir tmp;
    /**
     * Note: NOT including any auth stuff here. The provider will pick up AWS credentials
     * from ~/.aws/credentials
     */
    auto yaml = fmt::format(R"foo(
        kms_hosts:
            kms_test:
                master_key: {0}
                aws_region: {1}
                aws_profile: {2}
                endpoint: '{3}'
                )foo"
        , kms_key_alias, kms_aws_region, kms_aws_profile, endpoint
    );

    co_await test_encrypted_commitlog(tmp, { { "key_provider", "KmsKeyProviderFactory" }, { "kms_host", "kms_test" } }, yaml);
}

SEASTAR_FIXTURE_TEST_CASE(test_kms_network_error, local_aws_kms_wrapper, *check_run_test_decorator("ENABLE_KMS_TEST", true)) {
    tmpdir tmp;
    std::string host;

    if (endpoint.empty()) { 
        host = "https://" + make_aws_host(kms_aws_region, "kms");
        // TODO: cannot run a proxy here, because REST calls to
        // AWS are dependent on proper HTTP host headers (for virt host resolve)
        // Need to build a real http proxy for this to work
        BOOST_TEST_MESSAGE("Cannot run network proxy for actual AWS endpoint. Skipping test.");
        co_return;
    } else {
        host = endpoint;
    }

    co_await network_error_test_helper(tmp, host, [&](const auto& proxy) {
        auto yaml = fmt::format(R"foo(
            kms_hosts:
                kms_test:
                    master_key: {0}
                    aws_region: {1}
                    aws_profile: {2}
                    endpoint: http://{3}
                    key_cache_expiry: 1ms
                    )foo"
            , kms_key_alias, kms_aws_region, kms_aws_profile, proxy.address()
        );
        return std::make_tuple(scopts_map({ { "key_provider", "KmsKeyProviderFactory" }, { "kms_host", "kms_test" } }), yaml);
    });
}

SEASTAR_FIXTURE_TEST_CASE(test_kms_key_cache_metrics, local_aws_kms_wrapper, *check_run_test_decorator("ENABLE_KMS_TEST", true)) {
    tmpdir tmp;
    /**
     * Note: NOT including any auth stuff here. The provider will pick up AWS credentials
     * from ~/.aws/credentials
     */
    auto yaml = fmt::format(R"foo(
        kms_hosts:
            kms_test:
                master_key: {0}
                aws_region: {1}
                aws_profile: {2}
                endpoint: '{3}'
                )foo"
        , kms_key_alias, kms_aws_region, kms_aws_profile, endpoint
    );

    co_await test_key_cache_metrics("'key_provider': 'KmsKeyProviderFactory', 'kms_host': 'kms_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
}

BOOST_AUTO_TEST_SUITE_END()

SEASTAR_TEST_CASE(test_system_info_encryption_includes_raft_tables) {
    tmpdir tmp;
    auto sysdir = tmp.path() / "system_keys";
    auto syskey = sysdir / "system" / "system_table_keytab";
    auto yaml = fmt::format("system_key_directory: {}", sysdir.string());

    co_await create_key_file(syskey, { { "AES/CBC/PKCSPadding", 128 }});

    test_provider_args args{
            .tmp = tmp,
            .extra_yaml = yaml,
    };

    auto [cfg, ext] = make_commitlog_config(args, {});

    co_await do_with_cql_env_thread(
            [](cql_test_env& env) {
                auto check_has_encryption = [&](schema_ptr s) {
                    auto it = s->extensions().find("scylla_encryption_options");
                    BOOST_REQUIRE_MESSAGE(it != s->extensions().end(),
                            fmt::format("Expected encryption extension on {}.{}",
                                    s->ks_name(), s->cf_name()));
                    BOOST_REQUIRE_MESSAGE(!it->second->is_placeholder(),
                            fmt::format("Encryption extension on {}.{} "
                                        "should not be a placeholder",
                                    s->ks_name(), s->cf_name()));
                };

                check_has_encryption(db::system_keyspace::raft());
            },
            cfg, {}, cql_test_init_configurables{ *ext });
}

SEASTAR_TEST_CASE(test_user_info_encryption) {
    tmpdir tmp;
    auto keyfile = tmp.path() / "secret_key";

    auto yaml = fmt::format(R"foo(
        user_info_encryption:
            enabled: True
            key_provider: LocalFileSystemKeyProviderFactory
            secret_key_file: {}
            cipher_algorithm: AES/CBC/PKCS5Padding
            secret_key_strength: 128
        )foo"
    , keyfile.string());

    co_await test_provider({}, tmp, yaml, 4, 1, "LocalFileSystemKeyProviderFactory" /* verify encrypted even though no kp in options*/);
}

SEASTAR_TEST_CASE(test_user_info_encryption_dont_allow_per_table_encryption) {
    tmpdir tmp;
    auto keyfile = tmp.path() / "secret_key";

    auto yaml = fmt::format(R"foo(
        allow_per_table_encryption: false
        user_info_encryption:
            enabled: True
            key_provider: LocalFileSystemKeyProviderFactory
            secret_key_file: {}
            cipher_algorithm: AES/CBC/PKCS5Padding
            secret_key_strength: 128
        )foo"
    , keyfile.string());

    try {
        co_await test_provider(
            fmt::format("'key_provider': 'LocalFileSystemKeyProviderFactory', 'secret_key_file': '{}', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", keyfile.string())
            , tmp, yaml, 4, 1
            );
        BOOST_FAIL("Should not reach");
    } catch (std::invalid_argument&) {
        // Ok. 
    }
}

// Checks that a node with user_info_encryption rejects the creation of a logstor table, because logstor does not
// encrypt its files and would keep the data in plain text (SCYLLADB-2394).
SEASTAR_TEST_CASE(test_user_info_encryption_rejects_logstor_table) {
    tmpdir tmp;
    auto ext = std::make_shared<db::extensions>();
    auto cfg = seastar::make_shared<db::config>(ext);
    cfg->data_file_directories({tmp.path().string()});
    cfg->experimental_features({db::experimental_features_t::feature::LOGSTOR});
    cfg->logstor_disk_size_in_mb(20);
    cfg->logstor_file_size_in_mb(1);
    {
        boost::program_options::options_description desc;
        boost::program_options::options_description_easy_init init(&desc);
        configurable::append_all(*cfg, init);
    }
    cfg->read_from_yaml(fmt::format(R"foo(
        user_info_encryption:
            enabled: True
            key_provider: LocalFileSystemKeyProviderFactory
            secret_key_file: {}
        )foo", (tmp.path() / "secret_key").string()));

    co_await do_with_cql_env_thread([] (cql_test_env& env) {
        env.execute_cql("create keyspace ls with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} "
                "and tablets = {'enabled': true}").get();
        auto is_rejected = exception_predicate::message_equals(
                "The 'logstor' storage engine does not support encryption, so a logstor table cannot use scylla_encryption_options "
                "(except key_provider 'none') or user_info_encryption");

        BOOST_REQUIRE_EXCEPTION(env.execute_cql("create table ls.t1 (pk text primary key, v text) with storage_engine = 'logstor'").get(),
                exceptions::configuration_exception, is_rejected);
        // The key provider 'none' selects the node-wide encryption, so it does not make the table unencrypted.
        BOOST_REQUIRE_EXCEPTION(env.execute_cql("create table ls.t2 (pk text primary key, v text) with storage_engine = 'logstor'"
                " and scylla_encryption_options = {'key_provider': 'none'}").get(),
                exceptions::configuration_exception, is_rejected);

        env.execute_cql("create table ls.t3 (pk text primary key, v text)").get();
    }, cfg, {}, cql_test_init_configurables{ *ext });
}

/*
    Simple test of GCP cloudkms provider. Uses scylladb GCP project "scylla-kms-test" and keys therein.

    Note: the above text blobs are service account credentials, including private keys. 
    _Never_ give any real priviledges to these accounts, as we are obviously exposing them here.

    User1 is assumed to have permissions to encrypt/decrypt using the given key
    User2 is assumed to _not_ have permissions to encrypt/decrypt using the given key, but permission to 
    impersonate User1.

    This test is parameterized with env vars:
    * ENABLE_GCP_TEST - set to non-zero (1/true) to run
    * GCP_USER_1_CREDENTIALS - set to credentials file for user1
    * GCP_USER_2_CREDENTIALS - set to credentials file for user2
    * GCP_KEY_NAME - set to <keychain>/<keyname> to override.
    * GCP_PROJECT_ID - set to test project
    * GCP_LOCATION - set to test location
*/

SEASTAR_FIXTURE_TEST_CASE(test_gcp_provider, local_gcp_kms_wrapper, *check_run_test_decorator("ENABLE_GCP_TEST", true)) {
    tmpdir tmp;
    {
        auto yaml = fmt::format(R"foo(
            gcp_hosts:
                gcp_test:
                    master_key: {0}
                    gcp_project_id: {1}
                    gcp_location: {2}
                    gcp_credentials_file: {3}
                    endpoint: '{4}'
                    )foo"
            , gcp_key_name, gcp_project_id, gcp_location, gcp_user_1_credentials, endpoint
        );

        co_await test_provider("'key_provider': 'GcpKeyProviderFactory', 'gcp_host': 'gcp_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
    }
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_provider_with_master_key_in_cf, local_gcp_kms_wrapper, *check_run_test_decorator("ENABLE_GCP_TEST", true)) {
    tmpdir tmp;
    {
        auto yaml = fmt::format(R"foo(
            gcp_hosts:
                gcp_test:
                    gcp_project_id: {1}
                    gcp_location: {2}
                    gcp_credentials_file: {3}
                    endpoint: '{4}'
                    )foo"
            , gcp_key_name, gcp_project_id, gcp_location, gcp_user_1_credentials, endpoint
        );

        // should fail
        try {
            try {
                co_await test_provider(
                    "'key_provider': 'GcpKeyProviderFactory', 'gcp_host': 'gcp_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128",
                    tmp,
                    yaml);
            } catch (std::nested_exception& ex) {
                std::rethrow_if_nested(ex);
            }
            BOOST_FAIL("Required an exception to be re-thrown");
        } catch (encryption::configuration_error&) {
            // EXPECTED
        } catch (...) {
            BOOST_FAIL(format("Unexpected exception: {}", std::current_exception()));
        }

        // should be ok
        co_await test_provider(fmt::format("'key_provider': 'GcpKeyProviderFactory', 'gcp_host': 'gcp_test', 'master_key': '{}', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", gcp_key_name)
            , tmp, yaml
            );
    }
}

/**
 * Verify that trying to access key materials with a user w/o permissions to encrypt/decrypt using cloudkms
 * fails.
*/
SEASTAR_FIXTURE_TEST_CASE(test_gcp_provider_with_invalid_user, local_gcp_kms_wrapper, *check_run_test_decorator("ENABLE_GCP_TEST", true)) {
    tmpdir tmp;
    {
        auto yaml = fmt::format(R"foo(
            gcp_hosts:
                gcp_test:
                    master_key: {0}
                    gcp_project_id: {1}
                    gcp_location: {2}
                    gcp_credentials_file: {3}
                    endpoint: '{4}'
                    )foo"
            , gcp_key_name, gcp_project_id, gcp_location, gcp_user_2_credentials, endpoint
        );

        // should fail
        BOOST_REQUIRE_THROW(
            co_await test_provider("'key_provider': 'GcpKeyProviderFactory', 'gcp_host': 'gcp_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml)
            , std::exception
        );
    }
}

/**
 * Verify that impersonation of an allowed service account works. User1 can encrypt, but we run 
 * as User2. However, impersonating user1 will allow us do it ourselves.
*/
SEASTAR_FIXTURE_TEST_CASE(test_gcp_provider_with_impersonated_user, local_gcp_kms_wrapper, *check_run_test_decorator("ENABLE_GCP_TEST", true)) {
    tmpdir tmp;
    {
        auto buf = co_await read_text_file_fully(sstring(gcp_user_1_credentials));
        auto json = rjson::parse(std::string_view(buf.begin(), buf.end()));
        auto user1 = rjson::get<std::string>(json, "client_email");

        auto yaml = fmt::format(R"foo(
            gcp_hosts:
                gcp_test:
                    master_key: {0}
                    gcp_project_id: {1}
                    gcp_location: {2}
                    gcp_credentials_file: {3}
                    gcp_impersonate_service_account: {4}
                    gcp_iam_endpoint_override: '{5}'
                    endpoint: '{6}'
                    )foo"
            , gcp_key_name, gcp_project_id, gcp_location, gcp_user_2_credentials, user1, gcp_iam_endpoint_override, endpoint
        );

        co_await test_provider("'key_provider': 'GcpKeyProviderFactory', 'gcp_host': 'gcp_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
    }
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_network_error, local_gcp_kms_wrapper, *check_run_test_decorator("ENABLE_GCP_TEST", true)) {
    tmpdir tmp;
    std::string host;

    if (endpoint.empty()) { 
        host = "https://cloudkms.googleapis.com";
        // TODO: cannot run a proxy here, because REST calls to
        // GCP are dependent on proper HTTP host headers (for virt host resolve)
        // Need to build a real http proxy for this to work
        BOOST_TEST_MESSAGE("Cannot run network proxy for actual GCP endpoint. Skipping test.");
        co_return;
    } else {
        host = endpoint;
    }

    co_await network_error_test_helper(tmp, host, [&](const auto& proxy) {
        auto yaml = fmt::format(R"foo(
            gcp_hosts:
                gcp_test:
                    master_key: {0}
                    gcp_project_id: {1}
                    gcp_location: {2}
                    gcp_credentials_file: {3}
                    endpoint: http://{4}
                    key_cache_expiry: 1ms
                    )foo"
            , gcp_key_name, gcp_project_id, gcp_location, gcp_user_1_credentials, proxy.address()
        );
        return std::make_tuple(scopts_map({ { "key_provider", "GcpKeyProviderFactory" }, { "gcp_host", "gcp_test" } }), yaml);
    });
}

/**
 * Verify that a transient network error (e.g. ENETUNREACH while the NIC is being
 * reconfigured at startup) is retried instead of failing startup. The injected
 * error is nested, like the one from a failed metadata token fetch.
 */
SEASTAR_FIXTURE_TEST_CASE(test_gcp_retry_network_unreachable, local_gcp_kms_wrapper, *check_run_test_decorator("ENABLE_GCP_TEST", true)) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    testlog.debug("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    co_return;
#endif
    tmpdir tmp;

    auto yaml = fmt::format(R"foo(
        gcp_hosts:
            gcp_test:
                master_key: {0}
                gcp_project_id: {1}
                gcp_location: {2}
                gcp_credentials_file: {3}
                endpoint: '{4}'
                )foo"
        , gcp_key_name, gcp_project_id, gcp_location, gcp_user_1_credentials, endpoint
    );

    // The host verifies the master key on startup, on shard 0. Fail its first attempt.
    utils::get_local_injector().enable("gcp_host_network_unreachable", true);

    try {
        co_await test_provider("'key_provider': 'GcpKeyProviderFactory', 'gcp_host': 'gcp_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
    } catch (...) {
        BOOST_FAIL(format("Startup should survive the injected network error: {}", std::current_exception()));
    }

    // Check that the error was actually injected, i.e. startup survived it through
    // the retry. A one-shot injection disables itself once triggered.
    BOOST_REQUIRE(!utils::get_local_injector().is_enabled("gcp_host_network_unreachable"));
}

SEASTAR_FIXTURE_TEST_CASE(test_gcp_key_cache_metrics, local_gcp_kms_wrapper, *check_run_test_decorator("ENABLE_GCP_TEST", true)) {
    tmpdir tmp;
    {
        auto yaml = fmt::format(R"foo(
            gcp_hosts:
                gcp_test:
                    master_key: {0}
                    gcp_project_id: {1}
                    gcp_location: {2}
                    gcp_credentials_file: {3}
                    endpoint: '{4}'
                    )foo"
            , gcp_key_name, gcp_project_id, gcp_location, gcp_user_1_credentials, endpoint
        );

        co_await test_key_cache_metrics("'key_provider': 'GcpKeyProviderFactory', 'gcp_host': 'gcp_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
    }
}

// Note: cannot do the above test for gcp, because we can't use false endpoints there. Could mess with address resolution,
// but there is no infrastructure for that atm.

/*
    Simple test of Azure Key Provider.

    User1 is assumed to have permissions to wrap/unwrap using the given key.
    User2 is assumed to _not_ have permissions to wrap/unwrap using the given key.

    This test is parameterized with env vars:
    * ENABLE_AZURE_TEST - set to non-zero (1/true) to run Azure tests (enabled by default)
    * ENABLE_AZURE_TEST_REAL - set to non-zero (1/true) to run tests against real Azure services (disabled by default, same tests run against a local mock server regardless)
    * AZURE_TENANT_ID - the tenant where the principals live
    * AZURE_USER_1_CLIENT_ID - the client ID of user1
    * AZURE_USER_1_CLIENT_SECRET - the secret of user1
    * AZURE_USER_1_CLIENT_CERTIFICATE - the PEM-encoded certificate and private key of user1
    * AZURE_USER_2_CLIENT_ID - the client ID of user2
    * AZURE_USER_2_CLIENT_SECRET - the secret of user2
    * AZURE_USER_2_CLIENT_CERTIFICATE - the PEM-encoded certificate and private key of user2
    * AZURE_KEY_NAME - set to <vault_name>/<keyname>
*/

// TODO: this separation into two test runs, one mock, one maybe real is both 
// good and bad. Good, we ensure CI test both, but bad because we run tests 
// twice for maybe not great payout. Consider moving this to default fake, with
// option for CI to run real.
BOOST_AUTO_TEST_SUITE(azure_kms, *seastar::testing::async_fixture<azure_kms_fixture>(azure_mode::local))

static auto check_azure_mock_test_decorator() {
    return check_run_test_decorator("ENABLE_AZURE_TEST", true);
}

static auto check_azure_real_test_decorator() {
    return boost::unit_test::precondition([](boost::unit_test::test_unit_id){
        return check_run_test("ENABLE_AZURE_TEST", true)
            && check_run_test("ENABLE_AZURE_TEST_REAL", false);
    });
}

template<azure_mode M>
class mode_local_azure_kms_wrapper : public local_azure_kms_wrapper {
public:
    mode_local_azure_kms_wrapper()
        : local_azure_kms_wrapper(M)
    {}
};

using real_azure = mode_local_azure_kms_wrapper<azure_mode::real>;
using fake_azure = mode_local_azure_kms_wrapper<azure_mode::local>;

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_imds, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    tmpdir tmp;
    auto yaml = fmt::format(R"foo(
        azure_hosts:
            azure_test:
                master_key: {0}
                imds_endpoint: {1}
                )foo"
        , key_name, imds_endpoint
    );

    co_await test_provider("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
}

static future<> do_test_azure_provider_with_secret(const azure_test_env& azure) {
    tmpdir tmp;
    auto yaml = fmt::format(R"foo(
        azure_hosts:
            azure_test:
                master_key: {0}
                azure_tenant_id: {1}
                azure_client_id: {2}
                azure_client_secret: {3}
                azure_authority_host: {5}
                )foo"
        , azure.key_name, azure.tenant_id, azure.user_1_client_id, azure.user_1_client_secret, azure.user_1_client_certificate, azure.authority_host
    );

    co_await test_provider("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_secret, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    co_await do_test_azure_provider_with_secret(*this);
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_secret_real, real_azure, *check_azure_real_test_decorator()) {
    co_await do_test_azure_provider_with_secret(*this);
}

static future<> do_test_azure_provider_with_certificate(const azure_test_env& azure) {
    tmpdir tmp;
    auto yaml = fmt::format(R"foo(
        azure_hosts:
            azure_test:
                master_key: {0}
                azure_tenant_id: {1}
                azure_client_id: {2}
                azure_client_certificate_path: {4}
                azure_authority_host: {5}
                )foo"
        , azure.key_name, azure.tenant_id, azure.user_1_client_id, azure.user_1_client_secret, azure.user_1_client_certificate, azure.authority_host
    );

    co_await test_provider("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_certificate, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    co_await do_test_azure_provider_with_certificate(*this);
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_certificate_real, real_azure, *check_azure_real_test_decorator()) {
    co_await do_test_azure_provider_with_certificate(*this);
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_master_key_in_cf, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    tmpdir tmp;
    auto yaml = fmt::format(R"foo(
        azure_hosts:
            azure_test:
                azure_tenant_id: {1}
                azure_client_id: {2}
                azure_client_secret: {3}
                azure_authority_host: {5}
                )foo"
        , key_name, tenant_id, user_1_client_id, user_1_client_secret, user_1_client_certificate, authority_host
    );

    // should fail
    BOOST_REQUIRE_EXCEPTION(
        co_await test_provider("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml)
        , exceptions::configuration_exception, [](const exceptions::configuration_exception& e) {
            try {
                std::rethrow_if_nested(e);
            } catch (const encryption::configuration_error& inner) {
                return sstring(inner.what()).find("No master key set") != sstring::npos;
            } catch (...) {
                return false; // Unexpected nested exception type
            }
            return false; // No nested exception
        }
    );

    // should be ok
    co_await test_provider(fmt::format("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'master_key': '{}', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", key_name)
        , tmp, yaml
        );
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_no_host, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    tmpdir tmp;
    auto yaml = R"foo(
        azure_hosts:
        )foo";

    // should fail
    BOOST_REQUIRE_EXCEPTION(
        co_await test_provider("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml)
        , std::invalid_argument
        , [](const std::invalid_argument& e) {
            return sstring(e.what()).find("is not defined in scylla.yaml") != sstring::npos;
        }
    );
}

/**
 * Verify that the Azure key provider throws if the provided Service Principal
 * credentials are incomplete. The provider will first fall back to the default
 * credentials source to detect credentials from the system (env vars, Azure CLI,
 * IMDS), and only after all these attempts fail will it throw.
 *
 * Note: Just in case we ever run these tests on Azure VMs, use a non-routable
 * IP address for the IMDS endpoint to ensure the connection will fail.
 */
SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_incomplete_creds, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    tmpdir tmp;
    auto yaml = fmt::format(R"foo(
        azure_hosts:
            azure_test:
                master_key: {0}
                azure_tenant_id: {1}
                azure_client_id: {2}
                imds_endpoint: http://127.0.0.255:1
                )foo"
        , key_name, tenant_id, user_1_client_id, user_1_client_secret, user_1_client_certificate
    );

    // should fail
    BOOST_REQUIRE_EXCEPTION(
        co_await test_provider("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml)
        , permission_error, [](const encryption::permission_error& e) {
            try {
                std::rethrow_if_nested(e);
            } catch (const azure::auth_error& inner) {
                return sstring(inner.what()).find("No credentials found in any source.") != sstring::npos;
            } catch (...) {
                return false; // Unexpected nested exception type
            }
            return false; // No nested exception
        }
    );
}

static future<> do_test_azure_provider_with_invalid_key(const azure_test_env& azure) {
    tmpdir tmp;
    auto vault = azure.key_name.substr(0, azure.key_name.find_last_of('/'));
    auto master_key = fmt::format("{}/nonexistentkey", vault);
    auto yaml = fmt::format(R"foo(
        azure_hosts:
            azure_test:
                master_key: {0}
                azure_tenant_id: {1}
                azure_client_id: {2}
                azure_client_secret: {3}
                azure_authority_host: {5}
                )foo"
        , master_key, azure.tenant_id, azure.user_1_client_id, azure.user_1_client_secret, azure.user_1_client_certificate, azure.authority_host
    );

    // should fail
    BOOST_REQUIRE_EXCEPTION(
        co_await test_provider("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml)
        , service_error, [](const service_error& e) {
            try {
                std::rethrow_if_nested(e);
            } catch (const encryption::vault_error& inner) {
                // Both error codes are valid depending on the scope of the role assignment:
                // - "Forbidden": key-scoped permissions
                // - "KeyNotFound": vault-scoped permissions
                return inner.code() == "Forbidden" || inner.code() == "KeyNotFound";
            } catch (...) {
                return false; // Unexpected nested exception type
            }
            return false; // No nested exception
        }
    );
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_invalid_key, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    co_await do_test_azure_provider_with_invalid_key(*this);
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_invalid_key_real, real_azure, *check_azure_real_test_decorator()) {
    co_await do_test_azure_provider_with_invalid_key(*this);
}

/**
 * Verify that trying to access key materials with a user w/o permissions to wrap/unwrap using vault
 * fails.
 */
static future<> do_test_azure_provider_with_invalid_user(const azure_test_env& azure) {
    tmpdir tmp;
    auto yaml = fmt::format(R"foo(
        azure_hosts:
            azure_test:
                master_key: {0}
                azure_tenant_id: {1}
                azure_client_id: {2}
                azure_client_secret: {3}
                azure_authority_host: {5}
                )foo"
        , azure.key_name, azure.tenant_id, azure.user_2_client_id, azure.user_2_client_secret, azure.user_2_client_certificate, azure.authority_host
    );

    // should fail
    BOOST_REQUIRE_EXCEPTION(
        co_await test_provider("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml)
        , permission_error, [](const permission_error& e) {
            try {
                std::rethrow_if_nested(e);
            } catch (const encryption::vault_error& inner) {
                return inner.code() == "Forbidden";
            } catch (...) {
                return false; // Unexpected nested exception type
            }
            return false; // No nested exception
        }
    );
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_invalid_user, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    co_await do_test_azure_provider_with_invalid_user(*this);
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_invalid_user_real, real_azure, *check_azure_real_test_decorator()) {
    co_await do_test_azure_provider_with_invalid_user(*this);
}

/**
 * Verify that the secret has higher precedence that the certificate.
 * Use the wrong user's certificate to make sure it causes the test to fail.
 */
static future<> do_test_azure_provider_with_both_secret_and_cert(const azure_test_env& azure) {
    tmpdir tmp;
    auto yaml = fmt::format(R"foo(
        azure_hosts:
            azure_test:
                azure_tenant_id: {1}
                azure_client_id: {2}
                azure_client_secret: {3}
                azure_client_certificate_path: {4}
                azure_authority_host: {5}
                )foo"
        , azure.key_name, azure.tenant_id, azure.user_1_client_id, azure.user_1_client_secret, azure.user_2_client_certificate, azure.authority_host
    );

    // should be ok
    co_await test_provider(fmt::format("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'master_key': '{}', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", azure.key_name)
        , tmp, yaml
        );
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_both_secret_and_cert, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    co_await do_test_azure_provider_with_both_secret_and_cert(*this);
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_provider_with_both_secret_and_cert_real, real_azure, *check_azure_real_test_decorator()) {
    co_await do_test_azure_provider_with_both_secret_and_cert(*this);
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_network_error, fake_azure, *check_azure_mock_test_decorator()) {
    tmpdir tmp;
    auto key = key_name.substr(key_name.find_last_of('/') + 1);
    co_await network_error_test_helper(tmp, imds_endpoint, [&](const auto& proxy) {
        auto yaml = fmt::format(R"foo(
            azure_hosts:
                azure_test:
                    master_key: http://{0}/{1}
                    azure_tenant_id: {2}
                    azure_client_id: {3}
                    azure_client_secret: {4}
                    azure_authority_host: {5}
                    key_cache_expiry: 1ms
                    )foo"
            , proxy.address(), key, tenant_id, user_1_client_id, user_1_client_secret, authority_host
        );
        return std::make_tuple(scopts_map({ { "key_provider", "AzureKeyProviderFactory" }, { "azure_host", "azure_test" } }), yaml);
    });
}

static future<> configure_azure_mock_server(const std::string& host, const unsigned int port, const std::string& service, const std::string& error_type, int repeat) {
    auto cln = http::client(socket_address(net::inet_address(host), uint16_t(port)));
    auto close_client = deferred_close(cln);
    auto req = http::request::make("POST", host, "/config/error");
    req._headers["Content-Length"] = "0";
    req.set_query_param("service", service);
    req.set_query_param("error_type", error_type);
    req.set_query_param("repeat", std::to_string(repeat));
    co_await cln.make_request(std::move(req), [](const http::reply&, input_stream<char>&&) -> future<> { return seastar::make_ready_future(); });
}

SEASTAR_FIXTURE_TEST_CASE(test_imds, fake_azure, *check_azure_mock_test_decorator()) {
    auto info = utils::http::parse_simple_url(imds_endpoint);
    auto host = info.host;
    auto port = info.port;

    // Create new credential object for each test case because it caches the token.
    {
        testlog.info("Testing IMDS success path");
        azure::managed_identity_credentials creds { fmt::format("{}:{}", host, port) };
        co_await creds.get_access_token("https://vault.azure.net/.default");
    }

    {
        testlog.info("Testing IMDS transient errors");
        azure::managed_identity_credentials creds { fmt::format("{}:{}", host, port) };
        co_await configure_azure_mock_server(host, port, "imds", "InternalError", 1);
        // expected to not throw
        co_await creds.get_access_token("https://vault.azure.net/.default");
    }

    {
        testlog.info("Testing IMDS non-transient errors");
        azure::managed_identity_credentials creds { fmt::format("{}:{}", host, port) };
        co_await configure_azure_mock_server(host, port, "imds", "NoIdentity", 1);
        BOOST_REQUIRE_THROW(
            co_await creds.get_access_token("https://vault.azure.net/.default"),
            azure::creds_auth_error
        );
    }
}

SEASTAR_FIXTURE_TEST_CASE(test_entra_sts, fake_azure, *check_azure_mock_test_decorator()) {
    auto info = utils::http::parse_simple_url(imds_endpoint);
    auto host = info.host;
    auto port = info.port;

    auto make_entra_creds = [&] {
        return azure::service_principal_credentials {
            "00000000-1111-2222-3333-444444444444",
            "mock-client-id",
            "mock-client-secret",
            "",
            fmt::format("http://{}:{}", host, port),
         };
    };

    // Create new credential object for each test case because it caches the token.
    {
        testlog.info("Testing Entra STS success path");
        auto creds = make_entra_creds();
        co_await creds.get_access_token("https://vault.azure.net/.default");
    }

    {
        testlog.info("Testing Entra STS transient errors");
        auto creds = make_entra_creds();
        co_await configure_azure_mock_server(host, port, "entra", "TemporarilyUnavailable", 1);
        // expected to not throw
        co_await creds.get_access_token("https://vault.azure.net/.default");
    }

    {
        testlog.info("Testing Entra STS non-transient errors");
        auto creds = make_entra_creds();
        co_await configure_azure_mock_server(host, port, "entra", "InvalidSecret", 1);
        BOOST_REQUIRE_THROW(
            co_await creds.get_access_token("https://vault.azure.net/.default"),
            azure::creds_auth_error
        );
    }
}

SEASTAR_FIXTURE_TEST_CASE(test_azure_host, fake_azure, *check_azure_mock_test_decorator()) {
    auto info = utils::http::parse_simple_url(imds_endpoint);
    auto host = info.host;
    auto port = info.port;

    class fake_encryption_context : public encryption::encryption_context {
    public:
        [[noreturn]]
        void not_implemented() const {
            throw std::runtime_error("Not implemented");
        }
        shared_ptr<key_provider> get_provider(const encryption::options&) override {
            not_implemented();
        }
        shared_ptr<system_key> get_system_key(const sstring&) override {
            not_implemented();
        }
        shared_ptr<kmip_host> get_kmip_host(const sstring&) override {
            not_implemented();
        }
        shared_ptr<kms_host> get_kms_host(const sstring&) override {
            not_implemented();
        }
        shared_ptr<gcp_host> get_gcp_host(const sstring&) override {
            not_implemented();
        }
        shared_ptr<azure_host> get_azure_host(const sstring&) override {
            not_implemented();
        }

        shared_ptr<key_provider> get_cached_provider(const sstring& id) const override {
            not_implemented();
        }
        void cache_provider(const sstring& id, shared_ptr<key_provider>) override {
            not_implemented();
        }

        const encryption_config& config() const override {
            not_implemented();
        }
        shared_ptr<symmetric_key> get_config_encryption_key() const override {
            not_implemented();
        }

        sharded<cql3::query_processor>& get_query_processor() const override {
            not_implemented();
        }
        sharded<service::storage_service>& get_storage_service() const override {
            not_implemented();
        }
        sharded<replica::database>& get_database() const override {
            not_implemented();
        }
        sharded<service::migration_manager>& get_migration_manager() const override {
            not_implemented();
        }

        seastar::scheduling_group cache_maintenance_group() const override {
            // return a non-default -> we should not be running the test in this group
            return debug::streaming_scheduling_group;
        }

        future<> start() override {
            not_implemented();
        }
        future<> stop() override {
            not_implemented();
        }
    };

    fake_encryption_context ctxt;

    key_info kinfo { .alg = "AES/CBC/PKCS5Padding", .len = 128};
    azure_host::host_options options {
        .imds_endpoint = fmt::format("http://{}:{}", host, port),
        .master_key = fmt::format("http://{}:{}/test-key", host, port),
    };

    {
        testlog.info("Testing Key Vault success path");
        azure_host azhost {ctxt, "azure_test", options};
        co_await azhost.get_or_create_key(kinfo, nullptr);
    }

    {
        testlog.info("Testing Key Vault transient errors");
        azure_host azhost {ctxt, "azure_test", options};
        co_await configure_azure_mock_server(host, port, "vault", "Throttled", 1);
        co_await azhost.get_or_create_key(kinfo, nullptr);
    }

    {
        testlog.info("Testing Key Vault non-transient errors");
        azure_host azhost {ctxt, "azure_test", options};
        co_await configure_azure_mock_server(host, port, "vault", "Forbidden", 1);
        BOOST_REQUIRE_THROW(
            co_await azhost.get_or_create_key(kinfo, nullptr),
            encryption::permission_error
        );
    }
}


SEASTAR_FIXTURE_TEST_CASE(test_azure_key_cache_metrics, local_azure_kms_wrapper, *check_azure_mock_test_decorator()) {
    tmpdir tmp;
    auto yaml = fmt::format(R"foo(
        azure_hosts:
            azure_test:
                master_key: {0}
                imds_endpoint: {1}
                )foo"
        , key_name, imds_endpoint
    );

    co_await test_key_cache_metrics("'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'azure_test', 'cipher_algorithm':'AES/CBC/PKCS5Padding', 'secret_key_strength': 128", tmp, yaml);
}

BOOST_AUTO_TEST_SUITE_END()
