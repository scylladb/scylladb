/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
 
#include <algorithm>
#include <string>
#include <tuple>
#include <unordered_set>
#include <variant>
#include <filesystem>
#include <yaml-cpp/yaml.h>

#include <boost/lexical_cast.hpp>
#include <seastar/util/log.hh>

#include "utils/s3/creds.hh"
#include "utils/http.hh"
#include "utils/rjson.hh"
#include "object_storage_endpoint_param.hh"

using namespace std::string_literals;

static auto format_url(std::string_view host, unsigned port, bool use_https) {
    return fmt::format("{}://{}:{}", use_https ? "https" : "http", host, port);
}

db::object_storage_endpoint_param::object_storage_endpoint_param(s3_storage s)
    : _data(std::move(s))
{}
db::object_storage_endpoint_param::object_storage_endpoint_param(std::string endpoint, s3::endpoint_config config)
    : object_storage_endpoint_param(s3_storage{format_url(endpoint, config.port, config.use_https), std::move(config.region), std::move(config.role_arn), true /* legacy_format */})
{}
db::object_storage_endpoint_param::object_storage_endpoint_param(gs_storage s)
    : _data(std::move(s))
{}
db::object_storage_endpoint_param::object_storage_endpoint_param(posix_storage s)
    : _data(std::move(s))
{}

db::object_storage_endpoint_param::object_storage_endpoint_param() = default;
db::object_storage_endpoint_param::object_storage_endpoint_param(const object_storage_endpoint_param&) = default;

std::string db::object_storage_endpoint_param::s3_storage::to_json_string() const {
    if (!name.empty()) {
        return fmt::format("{{ \"type\": \"s3\", \"uri\": \"{}\", \"aws_region\": \"{}\", \"iam_role_arn\": \"{}\" }}",
            endpoint, region, iam_role_arn
        );
    }
    if (!legacy_format) {
        return fmt::format("{{ \"type\": \"s3\", \"aws_region\": \"{}\", \"iam_role_arn\": \"{}\" }}",
            region, iam_role_arn
        );
    }

    auto url = utils::http::parse_simple_url(endpoint);
    return fmt::format("{{ \"port\": {}, \"use_https\": {}, \"aws_region\": \"{}\", \"iam_role_arn\": \"{}\" }}",
        url.port, url.is_https(), region, iam_role_arn
    );
}

std::string db::object_storage_endpoint_param::s3_storage::key() const {
    // The `endpoint` is full URL all the time, so only return it as a key
    // if it wasn't configured "the old way". In the latter case, split the
    // URL and return its host part to mimic the old behavior.

    if (!name.empty()) {
        return name;
    }
    if (!legacy_format) {
        return endpoint;
    }

    auto url = utils::http::parse_simple_url(endpoint);
    return url.host;
}

std::string db::object_storage_endpoint_param::gs_storage::to_json_string() const {
    if (!name.empty()) {
        return fmt::format("{{ \"type\": \"gs\", \"uri\": \"{}\", \"credentials_file\": \"{}\" }}",
            endpoint, credentials_file
        );
    }
    return fmt::format("{{ \"type\": \"gs\", \"credentials_file\": \"{}\" }}",
        credentials_file
    );
}

std::string db::object_storage_endpoint_param::gs_storage::key() const {
    return name.empty() ? endpoint : name;
}

std::string db::object_storage_endpoint_param::posix_storage::to_json_string() const {
    // path.native() may contain characters that are valid in a POSIX path but
    // must be escaped in JSON (e.g. '"' or '\\'), so quote it via rjson rather
    // than embedding it verbatim.
    return fmt::format("{{ \"type\": \"posix\", \"path\": {} }}",
        rjson::quote_json_string(sstring(path.native()))
    );
}

std::string db::object_storage_endpoint_param::posix_storage::key() const {
    // The path is normalized when the endpoint is decoded, so different
    // spellings of the same location (trailing slash, "."/"..") already
    // resolve to the same string and can be used directly as a key.
    return path.native();
}

bool db::object_storage_endpoint_param::is_s3_storage() const {
    return std::holds_alternative<s3_storage>(_data);
}

bool db::object_storage_endpoint_param::is_gs_storage() const {
    return std::holds_alternative<gs_storage>(_data);
}

bool db::object_storage_endpoint_param::is_posix_storage() const {
    return std::holds_alternative<posix_storage>(_data);
}

bool db::object_storage_endpoint_param::is_storage_of_type(std::string_view type) const {
    if (type == s3_type) {
        return is_s3_storage();
    }
    if (type == gs_type) {
        return is_gs_storage();
    }
    if (type == posix_type) {
        return is_posix_storage();
    }
    return false;
}

const db::object_storage_endpoint_param::s3_storage& db::object_storage_endpoint_param::get_s3_storage() const {
    return std::get<db::object_storage_endpoint_param::s3_storage>(_data);
}

const db::object_storage_endpoint_param::gs_storage& db::object_storage_endpoint_param::get_gs_storage() const {
    return std::get<db::object_storage_endpoint_param::gs_storage>(_data);
}

const db::object_storage_endpoint_param::posix_storage& db::object_storage_endpoint_param::get_posix_storage() const {
    return std::get<db::object_storage_endpoint_param::posix_storage>(_data);
}

std::strong_ordering db::object_storage_endpoint_param::operator<=>(const object_storage_endpoint_param&) const = default;
bool db::object_storage_endpoint_param::operator==(const object_storage_endpoint_param&) const = default;

std::string db::object_storage_endpoint_param::to_json_string() const {
    return std::visit([](auto& o) { return o.to_json_string(); }, _data);
}

std::string db::object_storage_endpoint_param::key() const {
    return std::visit([](auto& o) { return o.key(); }, _data);
}

const std::string& db::object_storage_endpoint_param::endpoint() const {
    return std::visit([] (auto& o) -> const std::string& { return o.endpoint; }, _data);
}

bool db::object_storage_endpoint_param::s3_storage::same_client_settings(const s3_storage& o) const {
    return std::tie(region, iam_role_arn) == std::tie(o.region, o.iam_role_arn);
}

bool db::object_storage_endpoint_param::gs_storage::same_client_settings(const gs_storage& o) const {
    return credentials_file == o.credentials_file;
}

bool db::object_storage_endpoint_param::same_client_settings(const object_storage_endpoint_param& o) const {
    return _data.index() == o._data.index() && std::visit([&o] (auto& s) {
        return s.same_client_settings(std::get<std::decay_t<decltype(s)>>(o._data));
    }, _data);
}

const std::string& db::object_storage_endpoint_param::type() const {
    if (is_s3_storage()) {
        return s3_type;
    } else if (is_gs_storage()) {
        return gs_type;
    } else if (is_posix_storage()) {
        return posix_type;
    }
    throw std::runtime_error("Should not reach");
}

db::object_storage_endpoint_param db::object_storage_endpoint_param::decode(const YAML::Node& node) {
    auto name = node["name"];
    auto type = node["type"];
    auto uri = node["uri"];

    auto get_opt = [](auto& node, const std::string& key, auto def) {
        auto tmp = node[key];
        return tmp ? tmp.template as<std::decay_t<decltype(def)>>() : def;
    };
    if (uri && uri.as<std::string>().empty()) {
        throw std::invalid_argument(fmt::format("Endpoint {} has an empty uri", name.as<std::string>()));
    }
    // aws s3 endpoint. 
    if (!type || type.as<std::string>() == s3_type) {
        s3_storage ep;
        auto endpoint = name.as<std::string>();
        if (uri) {
            ep.name = std::move(endpoint);
            endpoint = uri.as<std::string>();
        }
        ep.legacy_format = (!endpoint.starts_with("http://") && !endpoint.starts_with("https://"));
        if (uri && ep.legacy_format) {
            throw std::invalid_argument(fmt::format("Endpoint {} has uri {}, expected an http:// or https:// URL", ep.name, endpoint));
        }
        if (!ep.legacy_format) {
            // The parser the client uses, so that what is accepted here can be connected to.
            utils::http::parse_simple_url(endpoint);
        }

        if (!ep.legacy_format) {
            ep.endpoint = std::move(endpoint);
        } else {
            ep.endpoint = format_url(endpoint, node["port"].as<unsigned>(), node["https"].as<bool>(false));
        }

        auto aws_region = node["aws_region"];
        if (aws_region) {
            ep.region = aws_region.as<std::string>();
        } else if (const char* env_region = std::getenv("AWS_DEFAULT_REGION")) {
            ep.region = env_region;
        }
        if (ep.region.empty()) {
            throw std::invalid_argument(fmt::format("Endpoint {} has no region, set aws_region or AWS_DEFAULT_REGION", ep.endpoint));
        }
        ep.iam_role_arn = get_opt(node, "iam_role_arn", ""s);

        return object_storage_endpoint_param{std::move(ep)};
    }
    // GCS endpoint
    if (type.as<std::string>() == gs_type) {
        gs_storage ep;
        ep.endpoint = name.as<std::string>();
        if (uri) {
            ep.name = std::move(ep.endpoint);
            ep.endpoint = uri.as<std::string>();
        }
        if (!ep.endpoint.empty() && ep.endpoint != "default") {
            utils::http::parse_simple_url(ep.endpoint);
        }
        ep.credentials_file = get_opt(node, "credentials_file", ""s);

        return object_storage_endpoint_param(std::move(ep));
    }
    // locally-mounted POSIX path endpoint
    if (type.as<std::string>() == posix_type) {
        std::filesystem::path path = name.as<std::string>();
        if (!path.is_absolute()) {
            throw std::invalid_argument(fmt::format(
                "posix object storage endpoint requires an absolute path, got '{}'", path.native()));
        }
        // Normalize the path lexically (collapsing redundant separators,
        // trailing slashes and "."/".." components) so that different spellings
        // of the same location map to one endpoint and key(). Unlike
        // canonical() this does not touch the filesystem: symlinks are not
        // resolved and the path need not exist. Whether the mount actually
        // exists is validated later, when the object storage client is created.
        auto normalized = path.lexically_normal();
        // lexically_normal() keeps a trailing separator for inputs like
        // "/mnt/backup/" or "/mnt/backup/."; drop it so those map to the same
        // key as "/mnt/backup".
        if (!normalized.has_filename()) {
            normalized = normalized.parent_path();
        }
        return object_storage_endpoint_param(posix_storage{std::move(normalized)});
    }
    // TODO: other types
    throw std::invalid_argument(fmt::format("Could not decode object_storage_endpoint_param: {}", boost::lexical_cast<std::string>(node)));
}

std::string db::object_storage_endpoint_param::canonical_list_json(std::string_view text) {
    rjson::value doc;
    try {
        doc = rjson::parse(text);
    } catch (...) {
        throw std::invalid_argument(fmt::format("the value is not JSON: {}", std::current_exception()));
    }
    if (!doc.IsArray()) {
        throw std::invalid_argument("the value is not a list");
    }
    for (rapidjson::SizeType i = 0; i < doc.Size(); ++i) {
        const auto& entry = doc[i];
        if (!entry.IsObject()) {
            throw std::invalid_argument(fmt::format("entry {}: not an object", i));
        }
        static const std::unordered_set<std::string_view> known_keys{
            "name", "type", "uri", "port", "https", "aws_region", "iam_role_arn", "credentials_file"};
        std::unordered_set<std::string_view> keys;
        std::string_view type = s3_type;
        std::string_view name;
        for (auto it = entry.MemberBegin(); it != entry.MemberEnd(); ++it) {
            const auto key = rjson::to_string_view(it->name);
            if (!known_keys.contains(key)) {
                throw std::invalid_argument(fmt::format("entry {}: unknown key {}", i, key));
            }
            if (!keys.insert(key).second) {
                throw std::invalid_argument(fmt::format("entry {}: the key {} is given twice", i, key));
            }
            // What decode() reads as a number and as a boolean; every other member is text.
            const auto& value = it->value;
            bool right_type = value.IsString();
            if (key == "port") {
                right_type = value.IsUint();
            } else if (key == "https") {
                right_type = value.IsBool();
            }
            if (!right_type) {
                throw std::invalid_argument(fmt::format("entry {}: the value of {} has the wrong JSON type", i, key));
            }
            if (key == "name" && value.GetStringLength() == 0) {
                throw std::invalid_argument(fmt::format("entry {}: the value of name is empty", i));
            }
            if (key == "port" && (value.GetUint() == 0 || value.GetUint() > 65535)) {
                throw std::invalid_argument(fmt::format("entry {}: the value of port is not in the range 1..65535", i));
            }
            if (key == "type") {
                type = rjson::to_string_view(value);
            } else if (key == "name") {
                name = rjson::to_string_view(value);
            }
        }
        if (type != s3_type && type != gs_type) {
            throw std::invalid_argument(fmt::format("entry {}: the value of type is not {} or {}", i, s3_type, gs_type));
        }
        // decode() ignores a key that its branch for the type does not read.
        const auto other_type_keys = type == gs_type
                ? std::initializer_list<std::string_view>{"aws_region", "iam_role_arn", "port", "https"}
                : std::initializer_list<std::string_view>{"credentials_file"};
        for (auto key : other_type_keys) {
            if (keys.contains(key)) {
                throw std::invalid_argument(fmt::format("entry {}: the key {} does not apply to an entry of type {}", i, key, type));
            }
        }
        // A URL, in uri or in name, has its own port and scheme. decode() reads the two keys
        // only with a name that is a host.
        const bool url_address = keys.contains("uri") || name.starts_with("http://") || name.starts_with("https://");
        for (std::string_view key : {"port", "https"}) {
            if (url_address && keys.contains(key)) {
                throw std::invalid_argument(fmt::format("entry {}: the key {} does not apply to an entry whose address is a URL", i, key));
            }
        }
    }
    return rjson::print(doc);
}

std::vector<db::object_storage_endpoint_param> db::object_storage_endpoint_param::parse_list(std::string_view text) {
    // Canonical JSON is a subset of YAML that the decoder of scylla.yaml reads as it is.
    const auto doc = YAML::Load(canonical_list_json(text));
    std::vector<object_storage_endpoint_param> endpoints;
    std::unordered_set<std::string> names;
    for (size_t i = 0; i < doc.size(); ++i) {
        try {
            auto ep = decode(doc[i]);
            // Entries with one address share a client, so they cannot build it differently.
            auto other = std::ranges::find_if(endpoints, [&ep] (const object_storage_endpoint_param& o) {
                return o.type() == ep.type() && o.endpoint() == ep.endpoint() && !o.same_client_settings(ep);
            });
            if (other != endpoints.end()) {
                throw std::invalid_argument(fmt::format("it has the address of endpoint {} with other settings", other->key()));
            }
            endpoints.push_back(std::move(ep));
        } catch (...) {
            throw std::invalid_argument(fmt::format("entry {}: {}", i, std::current_exception()));
        }
        // decode() falls back to AWS_DEFAULT_REGION, which differs between nodes, and the
        // list is applied on all of them.
        if (endpoints.back().is_s3_storage() && !doc[i]["aws_region"]) {
            throw std::invalid_argument(fmt::format("entry {}: an S3 entry needs aws_region", i));
        }
        if (!names.insert(endpoints.back().key()).second) {
            throw std::invalid_argument(fmt::format("entry {}: the name {} is used twice", i, endpoints.back().key()));
        }
    }
    return endpoints;
}

void db::object_storage_endpoint_param::check_update(const std::vector<object_storage_endpoint_param>& current, const std::vector<object_storage_endpoint_param>& next) {
    auto region = [] (const object_storage_endpoint_param& ep) -> std::string_view {
        return ep.is_s3_storage() ? std::string_view(ep.get_s3_storage().region) : std::string_view();
    };
    for (const auto& ep : next) {
        for (const auto& old : current) {
            if (old.key() == ep.key()) {
                if (old.type() != ep.type() || old.endpoint() != ep.endpoint() || region(old) != region(ep)) {
                    throw std::invalid_argument(fmt::format("endpoint {} changes its type, address or region, and only its credentials can change", ep.key()));
                }
            } else if (old.type() == ep.type() && old.endpoint() == ep.endpoint() && region(old) != region(ep)) {
                throw std::invalid_argument(fmt::format("endpoint {} has the address of endpoint {} with another region", ep.key(), old.key()));
            }
        }
    }
}

const std::string db::object_storage_endpoint_param::s3_type = "s3";
const std::string db::object_storage_endpoint_param::gs_type = "gs";
const std::string db::object_storage_endpoint_param::posix_type = "posix";

auto fmt::formatter<db::object_storage_endpoint_param>::format(const db::object_storage_endpoint_param& e, fmt::format_context& ctx) const
    -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(), "object_storage_endpoint_param{}", e.to_json_string());
}
