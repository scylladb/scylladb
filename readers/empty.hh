/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once
import scylla;

mutation_reader make_empty_mutation_reader(schema_ptr s, reader_permit permit);
