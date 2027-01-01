/*
 * Copyright 2016 ScylaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <seastar/http/httpd.hh>
#include <seastar/core/future.hh>

#include <functional>

#include "data_dictionary/data_dictionary.hh"

#include "gms/gossip_address_map.hh"
#include "replica/database_fwd.hh"
#include "tasks/task_manager.hh"
#include "seastarx.hh"

using request = http::request;
using reply = http::reply;

namespace compaction {
class compaction_manager;
}

namespace sstables {
class storage_manager;
class dictionary_service;
}

namespace service {

class load_meter;
class storage_proxy;
class storage_service;
class raft_group0_client;
class raft_group_registry;
class client_routes_service;

} // namespace service

class sstables_loader;

namespace streaming {
class stream_manager;
}

namespace gms {
    class inet_address;
}

namespace locator {

class token_metadata;
class shared_token_metadata;
class snitch_ptr;

} // namespace locator

namespace cql_transport { class controller; }
namespace db {
class snapshot_ctl;
class config;
class sstables_format_selector;
namespace pitr {
class archiver;
class history_uploader;
class replayer;
class restorer;
}
namespace view {
class view_builder;
}
}
namespace netw { class messaging_service; }
class repair_service;

namespace gms {

class gossiper;

}

namespace auth { class service; }

namespace tasks {
class task_manager;
}

namespace cql3 {
class query_processor;
}

namespace api {

// The HTTP server that serves the REST API, plus the few things every endpoint
// needs to go with it.
//
// This is deliberately not a place to park service references. A subsystem that
// wants endpoints of its own brings itself in instead: declare a
//
//     future<> set_server_foo(http_context&, sharded<foo>&);
//     future<> unset_server_foo(http_context&);
//
// pair below, let the setter register the routes with that sharded<foo>&
// captured into the handlers and the unsetter drop them again, and in main()
// call the setter once foo is up, paired with a defer_verbose_shutdown() that
// calls the unsetter -- so the routes are gone before foo is.
//
// Done that way, nothing accumulates here that the whole of api/ could then
// reach whether it has any business with it or not, and what a given endpoint
// may touch is spelled out in the signature that registered it rather than
// implied by a context it shares with everyone else.
struct http_context {
    sstring api_dir;
    sstring api_doc;
    httpd::http_server_control http_server;

    // Hands out the data dictionary of the shard it is called on. The API
    // server listens on every shard, so a handler cannot be given a handle
    // bound to one of them. Set once the database is up; until then calling
    // it throws.
    std::function<data_dictionary::database()> data_dict;
};

future<> set_server_init(http_context& ctx);
future<> set_server_config(http_context& ctx, db::config& cfg);
future<> unset_server_config(http_context& ctx);
future<> set_server_snitch(http_context& ctx, sharded<locator::snitch_ptr>& snitch);
future<> unset_server_snitch(http_context& ctx);
future<> set_server_storage_service(http_context& ctx, sharded<service::storage_service>& ss, sharded<db::snapshot_ctl>&, sharded<db::pitr::archiver>&, service::raft_group0_client&);
future<> unset_server_storage_service(http_context& ctx);
future<> set_server_sstable_dicts(http_context& ctx, sharded<sstables::dictionary_service>& dicts, service::raft_group0_client&);
future<> unset_server_sstable_dicts(http_context& ctx);
future<> set_server_client_routes(http_context& ctx, sharded<service::client_routes_service>& cr);
future<> unset_server_client_routes(http_context& ctx);
future<> set_server_sstables_loader(http_context& ctx, sharded<sstables_loader>& sst_loader);
future<> unset_server_sstables_loader(http_context& ctx);
future<> set_server_tablet_restore(http_context& ctx, sharded<sstables_loader>& sst_loader, sharded<db::pitr::restorer>& restorer,
        sharded<cql3::query_processor>& qp);
future<> unset_server_tablet_restore(http_context& ctx);
future<> set_server_view_builder(http_context& ctx, sharded<db::view::view_builder>& vb, sharded<gms::gossiper>& g);
future<> unset_server_view_builder(http_context& ctx);
future<> set_server_repair(http_context& ctx, sharded<repair_service>& repair, sharded<gms::gossip_address_map>& am);
future<> unset_server_repair(http_context& ctx);
future<> set_transport_controller(http_context& ctx, cql_transport::controller& ctl);
future<> unset_transport_controller(http_context& ctx);
future<> set_thrift_controller(http_context& ctx);
future<> unset_thrift_controller(http_context& ctx);
future<> set_server_authorization_cache(http_context& ctx, sharded<auth::service> &auth_service);
future<> unset_server_authorization_cache(http_context& ctx);
future<> set_server_snapshot(http_context& ctx, sharded<db::snapshot_ctl>& snap_ctl);
future<> unset_server_snapshot(http_context& ctx);
future<> set_server_token_metadata(http_context& ctx, sharded<locator::shared_token_metadata>& tm, sharded<gms::gossiper>& g);
future<> unset_server_token_metadata(http_context& ctx);
future<> set_server_gossip(http_context& ctx, sharded<gms::gossiper>& g);
future<> unset_server_gossip(http_context& ctx);
future<> set_server_column_family(http_context& ctx, sharded<replica::database>& db);
future<> unset_server_column_family(http_context& ctx);
future<> set_server_messaging_service(http_context& ctx, sharded<netw::messaging_service>& ms);
future<> unset_server_messaging_service(http_context& ctx);
future<> set_server_storage_proxy(http_context& ctx, sharded<service::storage_proxy>& proxy);
future<> unset_server_storage_proxy(http_context& ctx);
future<> set_server_stream_manager(http_context& ctx, sharded<streaming::stream_manager>& sm);
future<> unset_server_stream_manager(http_context& ctx);
future<> set_hinted_handoff(http_context& ctx, sharded<service::storage_proxy>& p, sharded<gms::gossiper>& g);
future<> unset_hinted_handoff(http_context& ctx);
future<> set_hinted_handoff_test(http_context& ctx, sharded<service::storage_proxy>& p);
future<> unset_hinted_handoff_test(http_context& ctx);
future<> set_server_compaction_manager(http_context& ctx, sharded<compaction::compaction_manager>& cm);
future<> unset_server_compaction_manager(http_context& ctx);
future<> set_server_storage_manager(http_context& ctx, sharded<sstables::storage_manager>& sstm);
future<> unset_server_storage_manager(http_context& ctx);
future<> set_server_done(http_context& ctx);
future<> set_server_task_manager(http_context& ctx, sharded<tasks::task_manager>& tm, lw_shared_ptr<db::config> cfg, sharded<gms::gossiper>& gossiper);
future<> unset_server_task_manager(http_context& ctx);
future<> set_server_task_manager_test(http_context& ctx, sharded<tasks::task_manager>& tm);
future<> unset_server_task_manager_test(http_context& ctx);
future<> set_server_tasks_compaction_module(http_context& ctx, sharded<replica::database>& db, sharded<db::snapshot_ctl>& snap_ctl);
future<> unset_server_tasks_compaction_module(http_context& ctx);
future<> set_server_raft(http_context&, sharded<service::raft_group_registry>&);
future<> unset_server_raft(http_context&);
future<> set_load_meter(http_context& ctx, service::load_meter& lm);
future<> unset_load_meter(http_context& ctx);
future<> set_server_cql_server_test(http_context& ctx, cql_transport::controller& ctl);
future<> unset_server_cql_server_test(http_context& ctx);
future<> set_server_service_levels(http_context& ctx, cql_transport::controller& ctl, sharded<cql3::query_processor>& qp);
future<> set_server_commitlog(http_context& ctx, sharded<replica::database>&);
future<> unset_server_commitlog(http_context& ctx);
future<> set_server_continuous_backup(http_context& ctx, sharded<db::pitr::replayer>& replayer,
        sharded<db::pitr::history_uploader>& history_uploader);
future<> unset_server_continuous_backup(http_context& ctx);

}
