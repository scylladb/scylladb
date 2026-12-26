/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <ranges>
#include "data_dictionary.hh"
#include "cql3/description.hh"
#include "data_dictionary/consistency_config_options.hh"
#include "impl.hh"
#include "user_types_metadata.hh"
#include "keyspace_metadata.hh"
#include "schema/schema.hh"
#include "cql3/util.hh"
#include "gms/feature_service.hh"
#include <fmt/core.h>
#include <fmt/ranges.h>
#include <fmt/std.h>
#include <ios>
#include <ostream>
#include <array>
#include "replica/database.hh"
#include "utils/overloaded_functor.hh"
#include "locator/abstract_replication_strategy.hh"

namespace data_dictionary {

using namespace std::string_view_literals;

// The STORAGE option choosing a storage_options::disk_cache_mode, and its values.
static constexpr auto disk_cache_option = "disk_cache"sv;
static constexpr auto disk_cache_none = "none"sv;
static constexpr auto disk_cache_pages = "pages"sv;

schema_ptr
table::schema() const {
    return _ops->get_table_schema(*this);
}

std::optional<keyspace>
table::keyspace() const {
    return _ops->get_table_keyspace(*this);
}

bool
table::uses_tablets() const {
    return _ops->get_table_uses_tablets(*this);
}

const std::vector<view_ptr>&
table::views() const {
    return _ops->get_table_views(*this);
}

const secondary_index::secondary_index_manager&
table::get_index_manager() const {
    return _ops->get_index_manager(*this);
}

db_clock::time_point
table::get_truncation_time() const {
    return _ops->get_truncation_time(*this);
}

lw_shared_ptr<keyspace_metadata>
keyspace::metadata() const {
    return _ops->get_keyspace_metadata(*this);
}

const user_types_metadata&
keyspace::user_types() const {
    return metadata()->user_types();
}

bool
keyspace::is_internal() const {
    return _ops->is_internal(*this);
}

bool
keyspace::uses_tablets() const {
    return metadata()->uses_tablets();
}

const locator::abstract_replication_strategy&
keyspace::get_replication_strategy() const {
    return _ops->get_replication_strategy(*this);
}

const table_schema_version&
database::get_version() const {
    return _ops->get_version(*this);
}

std::optional<keyspace>
database::try_find_keyspace(std::string_view name) const {
    return _ops->try_find_keyspace(*this, name);
}

bool
database::has_keyspace(std::string_view name) const {
    return bool(try_find_keyspace(name));
}

keyspace
database::find_keyspace(std::string_view name) const {
    auto ks = try_find_keyspace(name);
    if (!ks) {
        throw no_such_keyspace(name);
    }
    return *ks;
}

std::vector<keyspace>
database::get_keyspaces() const {
    return _ops->get_keyspaces(*this);
}

std::vector<sstring> 
database::get_user_keyspaces() const {
    return _ops->get_user_keyspaces(*this);
}

std::vector<sstring> 
database::get_all_keyspaces() const {
    return _ops->get_all_keyspaces(*this);
}

std::vector<table>
database::get_tables() const {
    return _ops->get_tables(*this);
}

std::optional<table>
database::try_find_table(std::string_view ks, std::string_view table) const {
    return _ops->try_find_table(*this, ks, table);
}

table
database::find_table(std::string_view ks, std::string_view table) const {
    auto t = try_find_table(ks, table);
    if (!t) {
        throw no_such_column_family(ks, table);
    }
    return *t;
}

std::optional<table>
database::try_find_table(table_id id) const {
    return _ops->try_find_table(*this, id);
}

table
database::find_column_family(table_id uuid) const {
    auto t = try_find_table(uuid);
    if (!t) {
        throw no_such_column_family(uuid);
    }
    return *t;
}

schema_ptr
database::find_schema(std::string_view ks, std::string_view table) const {
    return find_table(ks, table).schema();
}

schema_ptr
database::find_schema(table_id uuid) const {
    return find_column_family(uuid).schema();
}

bool
database::has_schema(std::string_view ks_name, std::string_view cf_name) const {
    return bool(try_find_table(ks_name, cf_name));
}

table
database::find_column_family(schema_ptr s) const {
    return find_column_family(s->id());
}

schema_ptr
database::find_indexed_table(std::string_view ks_name, std::string_view index_name) const {
    return _ops->find_indexed_table(*this, ks_name, index_name);
}

sstring
database::get_available_index_name(std::string_view ks_name, std::string_view table_name,
        std::optional<sstring> index_name_root) const {
    return _ops->get_available_index_name(*this, ks_name, table_name, index_name_root);
}

std::set<sstring>
database::existing_index_names(std::string_view ks_name, std::string_view cf_to_exclude) const {
    return _ops->existing_index_names(*this, ks_name, cf_to_exclude);
}

schema_ptr
database::get_cdc_base_table(std::string_view ks_name, std::string_view table_name) const {
    return get_cdc_base_table(*find_table(ks_name, table_name).schema());
}

schema_ptr
database::get_cdc_base_table(const schema& s) const {
    return _ops->get_cdc_base_table(*this, s);
}

const db::extensions& 
database::extensions() const {
    return _ops->get_extensions(*this);
}

const gms::feature_service&
database::features() const {
    return _ops->get_features(*this);
}

const db::config&
database::get_config() const {
    return _ops->get_config(*this);
}

replica::database&
database::real_database() const {
    return _ops->real_database(*this);
}

replica::database* database::real_database_ptr() const {
    return _ops->real_database_ptr(*this);
}

impl::~impl() = default;

keyspace_metadata::keyspace_metadata(std::string_view name,
             std::string_view strategy_name,
             locator::replication_strategy_config_options strategy_options,
             std::optional<unsigned> initial_tablets,
             std::optional<consistency_config_option> consistency_option,
             bool durable_writes,
             std::vector<schema_ptr> cf_defs,
             user_types_metadata user_types,
             storage_options storage_opts,
             std::optional<locator::replication_strategy_config_options> next_options,
             std::map<sstring, sstring> config_options,
             std::map<sstring, sstring> preferred_rack)
    : _name{name}
    , _strategy_name{locator::abstract_replication_strategy::to_qualified_class_name(strategy_name.empty() ? "NetworkTopologyStrategy" : strategy_name)}
    , _strategy_options{std::move(strategy_options)}
    , _next_strategy_options{std::move(next_options)}
    , _initial_tablets(initial_tablets)
    , _durable_writes{durable_writes}
    , _user_types{std::move(user_types)}
    , _storage_options(make_lw_shared<storage_options>(std::move(storage_opts)))
    , _consistency_option(consistency_option)
    , _config_options(std::move(config_options))
    , _preferred_rack(std::move(preferred_rack))
{
    for (auto&& s : cf_defs) {
        _cf_meta_data.emplace(s->cf_name(), s);
    }
}

void keyspace_metadata::validate(const gms::feature_service& fs, const locator::topology& topology) const {
    using namespace locator;
    locator::replication_strategy_params params(strategy_options(), initial_tablets(), consistency_option());
    auto strategy = locator::abstract_replication_strategy::create_replication_strategy(strategy_name(), params, topology);
    strategy->validate_options(fs, topology);
    if (!params.initial_tablets && is_strongly_consistent(params.consistency)) {
        throw exceptions::configuration_exception("Only eventual consistency is supported for non-tablet keyspaces");
    }
    if (params.consistency && !fs.strongly_consistent_tables) {
        throw exceptions::configuration_exception("The strongly_consistent_tables feature must be enabled to use a consistency option");
    }
    if (params.consistency && *params.consistency == data_dictionary::consistency_config_option::local) {
        throw exceptions::configuration_exception("Local consistency is not supported yet");
    }
    if (!_preferred_rack.empty()) {
        if (params.consistency.value_or(data_dictionary::consistency_config_option::eventual) == data_dictionary::consistency_config_option::eventual) {
            throw exceptions::configuration_exception("preferred_rack requires strong consistency");
        }
        if (*params.consistency == data_dictionary::consistency_config_option::global && _preferred_rack.size() > 1) {
            throw exceptions::configuration_exception("Only a single preferred_rack entry is supported with global consistency");
        }
    }
    for (const auto& [dc, rack] : _preferred_rack) {
        auto it = strategy_options().find(dc);
        if (it == strategy_options().end()) {
            throw exceptions::configuration_exception(
                fmt::format("preferred_rack references datacenter '{}' which is not in the replication options", dc));
        }
        auto rf = locator::abstract_replication_strategy::parse_replication_factor(it->second);
        if (!rf.is_rack_based()) {
            throw exceptions::configuration_exception(
                fmt::format("preferred_rack requires rack-based replication for datacenter '{}', but replication factor is numeric", dc));
        }
        const auto& rack_list = rf.get_rack_list();
        if (std::find(rack_list.begin(), rack_list.end(), rack) == rack_list.end()) {
            throw exceptions::configuration_exception(
                fmt::format("preferred_rack '{}' is not in the replication rack list for datacenter '{}': {}", rack, dc, rack_list));
        }
    }
    auto* os = std::get_if<storage_options::object_storage>(&get_storage_options().value);
    if (os && os->disk_cache != storage_options::disk_cache_mode::none) {
        if (!fs.object_storage_page_cache) {
            throw exceptions::configuration_exception(fmt::format("STORAGE option '{}' cannot be used until all nodes in the cluster enable this feature",
                    disk_cache_option));
        }
        // With tablets, whole sstables move between nodes and shards, so the
        // page cache can follow its sstables or be dropped along with them.
        if (!params.initial_tablets) {
            throw exceptions::configuration_exception(fmt::format("STORAGE option '{}' is only supported in keyspaces with tablets",
                    disk_cache_option));
        }
    }
}

locator::replication_strategy_config_options keyspace_metadata::strategy_options_v1() const {
    auto opts = _strategy_options;
    for (auto& [key, value] : opts) {
        if (std::holds_alternative<locator::rack_list>(value)) {
            opts[key] = to_sstring(std::get<locator::rack_list>(value).size());
        }
    }
    return opts;
}

lw_shared_ptr<keyspace_metadata>
keyspace_metadata::new_keyspace(std::string_view name,
                                std::string_view strategy_name,
                                locator::replication_strategy_config_options options,
                                std::optional<unsigned> initial_tablets,
                                std::optional<consistency_config_option> consistency_option,
                                bool durables_writes,
                                storage_options storage_opts,
                                std::vector<schema_ptr> cf_defs,
                                std::optional<locator::replication_strategy_config_options> next_options,
                                std::map<sstring, sstring> config_options,
                                std::map<sstring, sstring> preferred_rack)
{
    return ::make_lw_shared<keyspace_metadata>(name, strategy_name, options, initial_tablets, consistency_option, durables_writes, cf_defs, user_types_metadata{}, storage_opts, next_options, std::move(config_options), std::move(preferred_rack));
}

lw_shared_ptr<keyspace_metadata>
keyspace_metadata::new_keyspace(const keyspace_metadata& ksm) {
    return new_keyspace(ksm.name(), ksm.strategy_name(), ksm.strategy_options(), ksm.initial_tablets(), ksm.consistency_option(), ksm.durable_writes(), ksm.get_storage_options(), {}, ksm.next_strategy_options_opt(), ksm.config_options(), ksm.preferred_rack());
}

void keyspace_metadata::add_user_type(const user_type ut) {
    _user_types.add_type(ut);
}

void keyspace_metadata::remove_user_type(const user_type ut) {
    _user_types.remove_type(ut);
}

std::vector<schema_ptr> keyspace_metadata::tables() const {
    return _cf_meta_data
            | std::views::values
            | std::views::filter([] (const auto& s) { return !s->is_view(); })
            | std::ranges::to<std::vector<schema_ptr>>();
}

std::vector<view_ptr> keyspace_metadata::views() const {
    return _cf_meta_data
            | std::views::values
            | std::views::filter([] (const auto& s) { return s->is_view(); })
            | std::views::transform([] (auto& s) { return view_ptr(s); })
            | std::ranges::to<std::vector<view_ptr>>();
}

static storage_options::local local_from_map(const std::map<sstring, sstring>& values) {
    if (!values.empty()) {
        throw std::runtime_error("Local storage does not accept any custom options");
    }
    return {};
}

std::map<sstring, sstring> storage_options::local::to_map() const {
    return {};
}

std::string_view storage_options::local::name() const {
    return LOCAL_NAME;
}

static storage_options::object_storage object_storage_from_map(std::string_view type, const std::map<sstring, sstring>& values) {
    storage_options::object_storage options;
    const std::array<std::pair<sstring, std::string*>, 2> allowed_options {
        std::make_pair("bucket", &options.bucket),
        std::make_pair("endpoint", &options.endpoint),
    };
    for (auto& option : allowed_options) {
        if (auto it = values.find(option.first); it != values.end()) {
            *option.second = it->second;
        } else {
            throw std::runtime_error(fmt::format("Missing {} option: {}", type, option.first));
        }
    }
    size_t known_options = allowed_options.size();
    if (auto it = values.find(sstring(disk_cache_option)); it != values.end()) {
        if (it->second == disk_cache_pages) {
            options.disk_cache = storage_options::disk_cache_mode::pages;
        } else if (it->second != disk_cache_none) {
            throw std::runtime_error(fmt::format("Unknown {} value '{}'; allowed: {},{}", disk_cache_option, it->second,
                    disk_cache_none, disk_cache_pages));
        }
        ++known_options;
    }
    if (values.size() > known_options) {
        throw std::runtime_error(fmt::format("Extraneous options for {}: {}; allowed: {},{}",
            type, fmt::join(values | std::views::keys, ","),
            fmt::join(allowed_options | std::views::keys, ","), disk_cache_option));
    }
    options.type = std::string(type);
    return options;
}

std::map<sstring, sstring> storage_options::object_storage::to_map() const {
    std::map<sstring, sstring> ret{{"bucket", bucket},
                                   {"endpoint", endpoint}};
    // Without a disk cache, the map stays as it was before the option existed.
    if (disk_cache == disk_cache_mode::pages) {
        ret.emplace(disk_cache_option, disk_cache_pages);
    }
    return ret;
}

std::string_view storage_options::object_storage::name() const {
    return type;
}

bool storage_options::object_storage::operator==(const object_storage&) const = default;

bool storage_options::is_local_type() const noexcept {
    return std::holds_alternative<local>(value);
}

bool storage_options::is_object_storage_type() const noexcept {
    return std::holds_alternative<object_storage>(value);
}

bool storage_options::is_s3_type() const noexcept {
    return is_object_storage_type() && type_string() == S3_NAME;
}

bool storage_options::is_gs_type() const noexcept {
    return is_object_storage_type() && type_string() == GS_NAME;
}

const std::string storage_options::LOCAL_NAME = "LOCAL";
const std::string storage_options::S3_NAME = "S3";
const std::string storage_options::GS_NAME = "GS";

storage_options::value_type storage_options::from_map(std::string_view type, const std::map<sstring, sstring>& values) {
    if (type == LOCAL_NAME) {
        return local_from_map(values);
    }
    if (type == S3_NAME || type == GS_NAME) {
        return object_storage_from_map(type, values);
    }
    throw std::runtime_error(fmt::format("Unknown storage type: {}", type));
}

std::string_view storage_options::type_string() const {
    return std::visit([] (auto& opt) { return opt.name(); }, value);
}

std::map<sstring, sstring> storage_options::to_map() const {
    return std::visit([] (auto& opt) { return opt.to_map(); }, value);
}

bool storage_options::can_update_to(const storage_options& new_options) {
    // The 'disk_cache' option can be changed (see
    // replica::table::set_caches_pages()), but not where the sstables are.
    auto without_disk_cache = [] (value_type v) {
        if (auto* os = std::get_if<object_storage>(&v)) {
            os->disk_cache = disk_cache_mode::none;
        }
        return v;
    };
    return without_disk_cache(value) == without_disk_cache(new_options.value);
}

sstring storage_options::cannot_update_message(const storage_options& new_options) const {
    auto old_storage = std::get_if<object_storage>(&value);
    auto new_storage = std::get_if<object_storage>(&new_options.value);
    if (old_storage && new_storage && old_storage->type == new_storage->type) {
        // Name the options which changed: the type, which didn't, doesn't
        // say what can't be changed.
        std::vector<sstring> changes;
        auto check = [&] (std::string_view option, std::string_view from, std::string_view to) {
            if (from != to) {
                changes.push_back(fmt::format("'{}' from '{}' to '{}'", option, from, to));
            }
        };
        check("bucket", old_storage->bucket, new_storage->bucket);
        check("endpoint", old_storage->endpoint, new_storage->endpoint);
        if (!changes.empty()) {
            return fmt::format("Cannot alter storage options: changing {} is not supported", fmt::join(changes, " and "));
        }
    }
    return fmt::format("Cannot alter storage options: {} to {} is not supported", type_string(), new_options.type_string());
}

storage_options storage_options::append_to_object_storage_prefix(const sstring& s) const {
    // when restoring from object storage, the API of /storage_service/restore
    // provides:
    // 1. a shared prefix
    // 2. a list of sstables, each of which has its own partial path
    //
    // for example, assuming we have following API call:
    // - shared prefix: /bucket/ks/cf
    // - sstables
    //   - 3123/me-3gdq_0bki_2cvk01yl83nj0tp5gh-big-TOC.txt
    //   - 3123/me-3gdq_0bki_2edkg2vx4xtksugjj5-big-TOC.txt
    //   - 3245/me-3gdq_0bki_2cvk02wubgncy8qd41-big-TOC.txt
    //
    // note, this example shows three sstables from two different snapshot backups.
    //
    // we assume all sstables' locations share the same base prefix (storage_options::object_storage::prefix).
    // however, sstable in different backups have different prefixes. to handle this, we compose
    // a per-sstable prefix by concatenating the shared prefix and the "parent directory" of the
    // sstable's location. the resulting structure looks like:
    //
    // sstables:
    //   - prefix: /bucket/ks/cf/3123
    //     desc: me-3gdq_0bki_2cvk01yl83nj0tp5gh-big
    //   - prefix: /bucket/ks/cf/3123
    //     desc: me-3gdq_0bki_2edkg2vx4xtksugjj5-big
    //   - prefix: /bucket/ks/cf/3145
    //     desc: me-3gdq_0bki_2cvk02wubgncy8qd41-big
    SCYLLA_ASSERT(!is_local_type());
    storage_options ret = *this;
    if (s.empty()) {
        // scylla-manager should always pass sstables with non-empty dirname,
        // but still..
        return ret;
    }

    object_storage options = std::get<object_storage>(value);
    SCYLLA_ASSERT(options.location);
    options.location = seastar::format("{}/{}", *options.location, s);
    ret.value = std::move(options);
    return ret;
}

storage_options make_local_options(std::filesystem::path dir) {
    storage_options so;
    so.value = data_dictionary::storage_options::local { .dir = std::move(dir) };
    return so;
}

static std::string fqn_type(const std::string& fqn) {
    auto i = fqn.find_first_of(':');
    return fqn.substr(0, i) | std::views::transform(&toupper) | std::ranges::to<std::string>();
}

storage_options make_object_storage_options(const std::string& endpoint, const std::string& fqn, abort_source* as, storage_options::object_storage_layout layout) {
    std::string bucket;
    std::string object;
    auto type = fqn_type(fqn);
    object_storage_fqn_to_parts(fqn, type, bucket, object);
    object = std::filesystem::path(object).parent_path().string(); // remove the filename and trailing separator from the path
    return make_object_storage_options(endpoint, type, bucket, object, as, layout);
}

storage_options make_object_storage_options(const std::string& endpoint, const std::string& type, const std::string& bucket, const std::string& prefix, abort_source* as, storage_options::object_storage_layout layout) {
    storage_options so;
    storage_options::object_storage os{
        .bucket = std::move(bucket), .endpoint = endpoint, .location = std::move(prefix),
        .abort_source = as,
        .type = type | std::views::transform(&toupper) | std::ranges::to<std::string>(),
        .layout = layout
    };
    so.value = std::move(os);
    return so;
}

namespace fs = std::filesystem;
using namespace std::string_literals;

static fs::path object_store_canonicalize(const fs::path& path, std::string_view type) {
    if (!is_object_storage_fqn(path, type) || path.string().length() < (type.length() + 2)) {
        return path;
    }
    // Canonicalizing the original "<type>://" changes it to "<type>:/". Trim and re-add the "type://" prefix.
    auto canonical = path.lexically_normal().string().substr(type.length() + 2);
    return (type | std::views::transform(&tolower) | std::ranges::to<std::string>()) + "://"s + canonical;
}

bool is_object_storage_fqn(const fs::path& fqn, std::string_view type) {
    if (fqn.empty()) {
        return false;
    }
    std::string tmp = *(fqn.begin());
    return tmp.size() == (type.size() + 1) // additional ':'
        && tmp.back() == ':'
        // allow case insensitive checks, like type=S3 as well as type=s3. Only because ::name 
        // members (history) are upper case.
        && std::equal(tmp.begin(), tmp.begin() + type.size(), type.begin(), [](char c1, char c2) {
            return ::tolower(c1) == ::tolower(c2);
        })
        ;
}

bool object_storage_fqn_to_parts(const fs::path& fqn, std::string_view type, std::string& bucket_name, std::string& object_name) {
    if (!is_object_storage_fqn(fqn, type)) {
        return false;
    }

    const auto canonical = object_store_canonicalize(fqn, type);
    auto it = canonical.begin();

    // Expect at least two components: the scheme (e.g., "s3:") and the bucket name.
    if (std::distance(it, canonical.end()) < 2) {
        return false;
    }

    // Skip the scheme component.
    ++it;

    // The next component is the bucket name.
    bucket_name = it->string();

    // Advance to check for object parts.
    ++it;
    if (it == canonical.end()) {
        // No object parts – default to root.
        object_name = "/";
        return true;
    }

    // Combine remaining parts into the object path.
    fs::path obj;
    for (; it != canonical.end(); ++it) {
        obj /= *it;
    }

    object_name = obj.string().empty() ? "/" : obj.string();
    return true;
}

no_such_keyspace::no_such_keyspace(std::string_view ks_name)
    : runtime_error{fmt::format("Can't find a keyspace {}", ks_name)}
{
}

no_such_column_family::no_such_column_family(const table_id& uuid)
    : runtime_error{fmt::format("Can't find a column family with UUID {}", uuid)}
{
}

no_such_column_family::no_such_column_family(std::string_view ks_name, std::string_view cf_name)
    : runtime_error{fmt::format("Can't find a column family {} in keyspace {}", cf_name, ks_name)}
{
}

no_such_column_family::no_such_column_family(std::string_view ks_name, const table_id& uuid)
    : runtime_error{fmt::format("Can't find a column family with UUID {} in keyspace {}", uuid, ks_name)}
{
}

cql3::description keyspace_metadata::describe(const replica::database& db, cql3::with_create_statement with_create_statement) const {
    auto maybe_create_statement = std::invoke([&] -> std::optional<managed_string> {
        if (!with_create_statement) {
            return std::nullopt;
        }

        fragmented_ostringstream os;

        os << "CREATE KEYSPACE " << cql3::util::maybe_quote(_name)
           << " WITH replication = {'class': " << cql3::util::single_quote(_strategy_name);
        for (const auto& opt: _strategy_options) {
            os << ", " << cql3::util::single_quote(opt.first) << ": ";
            std::visit(overloaded_functor{
                [&os] (const sstring& str) {
                    os << cql3::util::single_quote(str);
                },
                [&os] (const std::vector<sstring>& vec) {
                    os << "[";
                    for (auto it = vec.begin(); it != vec.end(); ++it) {
                        if (it != vec.begin()) {
                            os << ", ";
                        }
                        os << cql3::util::single_quote(*it);
                    }
                    os << "]";
                }
            }, opt.second);
        }
        if (!_storage_options->is_local_type()) {
            os << "} AND storage = {'type': " << cql3::util::single_quote(sstring(_storage_options->type_string()));
            for (const auto& e : _storage_options->to_map()) {
                os << ", " << cql3::util::single_quote(e.first) << ": " << cql3::util::single_quote(e.second);
            }
        }
        os << "} AND durable_writes = " << fmt::to_string(_durable_writes);
        if (db.features().tablets) {
            if (_consistency_option) {
                os << " AND consistency = " << cql3::util::single_quote(consistency_config_option_to_string(*_consistency_option));
            }
            if (!_preferred_rack.empty()) {
                os << " AND preferred_rack = {" << fmt::to_string(fmt::join(_preferred_rack | std::views::transform([] (const auto& e) {
                    return format("{}: {}", cql3::util::single_quote(e.first), cql3::util::single_quote(e.second));
                }), ", ")) << "}";
            }
            if (!_initial_tablets.has_value()) {
                os << " AND tablets = {'enabled': false}";
            } else {
                os << format(" AND tablets = {{'enabled': true{}}}", _initial_tablets.value() ? format(", 'initial': {}", _initial_tablets.value()) : "");
            }
        }
        os << ";";

        return std::move(os).to_managed_string();
    });

    return cql3::description {
        .keyspace = name(),
        .type = "keyspace",
        .name = name(),
        .create_statement = std::move(maybe_create_statement)
    };
}

consistency_config_option consistency_config_option_from_string(const seastar::sstring& str) {
    if (str == "eventual") {
        return consistency_config_option::eventual;
    } else if (str == "local") {
        return consistency_config_option::local;
    } else if (str == "global") {
        return consistency_config_option::global;
    } else {
        throw exceptions::configuration_exception(fmt::format("Consistency option must be one of 'eventual', 'local', or 'global'; found: {}", str));
    }
}

seastar::sstring consistency_config_option_to_string(consistency_config_option option) {
    switch (option) {
    case consistency_config_option::eventual:
        return "eventual";
    case consistency_config_option::local:
        return "local";
    case consistency_config_option::global:
        return "global";
    }
}

} // namespace data_dictionary

template <>
struct fmt::formatter<data_dictionary::user_types_metadata> {
    constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }
    auto format(const data_dictionary::user_types_metadata& m, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
        return fmt::format_to(ctx.out(),
                              "org.apache.cassandra.config.UTMetaData@{}",
                              fmt::ptr(&m));
    }
};

auto fmt::formatter<data_dictionary::keyspace_metadata>::format(const data_dictionary::keyspace_metadata& m, fmt::format_context& ctx) const -> decltype(ctx.out()) {
    fmt::format_to(ctx.out(), "KSMetaData{{name={}, strategyClass={}, strategyOptions={}, nextStrategyOptions={}, cfMetaData={}, durable_writes={}, tablets=",
            m.name(), m.strategy_name(), m.strategy_options(), m.next_strategy_options_opt(), m.cf_meta_data(), m.durable_writes());
    if (m.initial_tablets()) {
        if (auto initial_tablets = m.initial_tablets().value()) {
            fmt::format_to(ctx.out(), "{{\"initial\":{}}}", initial_tablets);
        } else {
            fmt::format_to(ctx.out(), "{{\"enabled\":true}}");
        }
    } else {
        fmt::format_to(ctx.out(), "{{\"enabled\":false}}");
    }
    return fmt::format_to(ctx.out(), ", userTypes={}}}", m.user_types());
}

auto fmt::formatter<data_dictionary::storage_options>::format(const data_dictionary::storage_options& so, fmt::format_context& ctx) const -> decltype(ctx.out()) {
    auto type = so.type_string() | std::views::transform(&tolower) | std::ranges::to<std::string>();
    return std::visit(overloaded_functor {
        [&ctx] (const data_dictionary::storage_options::local& so) -> decltype(ctx.out()) {
            return fmt::format_to(ctx.out(), "{}", so.dir);
        },
        [&ctx, &type] (const data_dictionary::storage_options::object_storage& so) -> decltype(ctx.out()) {
            if (so.location) {
                return fmt::format_to(ctx.out(), "{}://{}/{}", type, so.bucket, *so.location);
            }
            return fmt::format_to(ctx.out(), "{}://{}", type, so.bucket);
        }
    }, so.value);
}
