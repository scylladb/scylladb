/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Modified by ScyllaDB
 * Copyright (C) 2015-present ScyllaDB
 */
#pragma once

#include "locator/production_snitch_base.hh"

namespace locator {

namespace ec2_snitch {

static constexpr const char* TOKEN_REQ_ENDPOINT = "/latest/api/token";
static constexpr const char* ZONE_NAME_QUERY_REQ = "/latest/meta-data/placement/availability-zone";
static constexpr const char* AWS_QUERY_SERVER_ADDR = "169.254.169.254";
static constexpr uint16_t AWS_QUERY_SERVER_PORT = 80;
static constexpr int AWS_API_CALL_RETRIES = 10;

} // namespace ec2_snitch

// Queries the EC2 instance metadata service.
future<sstring> aws_api_call(sstring addr, uint16_t port, const sstring cmd, std::optional<sstring> token);

} // namespace locator
