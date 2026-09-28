/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "seastarx.hh"
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <map>
#include <seastar/core/lowres_clock.hh>
#include "utils/chunked_vector.hh"

namespace seastar::http { struct request; }
namespace s3 { struct aws_credentials; }

// The declared below get_signature() method makes the Signature string for AWS
// authenticated requests as described in [1]. It can be used in two ways.
//
// First, if a request is about to be sent, the method can be used to create the
// signature value that'll later be included into Authorization header, Signature
// part. It's up to the caller to provide request with relevant headers and the
// signed_headers_map list.
//
// Second, for a received request this method can be used to calculate the signature
// that can later be compared with the request's Authorization header, Signature
// part for correctness.
//
// [1] https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-auth-using-authorization-header.html

namespace utils {

using hmac_sha256_digest = std::array<char, 32>;

namespace aws {

std::string get_signature(std::string_view access_key_id, std::string_view secret_access_key,
        std::string_view host, std::string_view canonical_uri, std::string_view method,
        std::optional<std::string_view> orig_datestamp, std::string_view signed_headers_str, const std::map<std::string_view, std::string_view>& signed_headers_map,
        const utils::chunked_vector<seastar::temporary_buffer<char>>* body_content, std::string_view region, std::string_view service, std::string_view query_string);

// Convenience alias not to pass obscure nullptr argument to get_signature()
inline constexpr utils::chunked_vector<seastar::temporary_buffer<char>>* unsigned_content = nullptr;
// Same for datestamp checking
inline auto omit_datestamp_expiration_check = std::nullopt;

std::string format_time_point(seastar::lowres_system_clock::time_point tp);

// Signs an outgoing request for the given service: sets x-amz-date, x-amz-content-sha256,
// x-amz-security-token for session credentials, and Authorization. Host, Content-MD5 and
// every x- header are signed. A null body_content signs UNSIGNED-PAYLOAD.
void sign_request(seastar::http::request& req, const s3::aws_credentials& creds, std::string_view region, std::string_view service,
        const utils::chunked_vector<seastar::temporary_buffer<char>>* body_content);

} // aws namespace
} // utils namespace
