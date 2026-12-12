/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once
#include <cstddef>
#include <seastar/util/bool_class.hh>

#include "utils/upload_progress.hh"

namespace s3 {
class client;
using upload_progress = utils::upload_progress;
// Copy with one CopyObject, without asking the size first.
using single_request = seastar::bool_class<struct single_request_tag>;
}
