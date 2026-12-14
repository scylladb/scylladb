/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once
import sstables.generation_type;

namespace sstables {

struct basic_info {
    generation_type generation;
    sstring origin;
    int64_t size;
};

}
