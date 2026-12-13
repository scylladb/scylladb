/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

namespace gms {
class feature_definition;
}

// The cluster features of the alternator component.
// Each is defined in the source file that uses it, and listed in
// gms/feature_service.cc - see gms::feature_definition.
namespace alternator::features {

extern gms::feature_definition alternator_composite_gsi_keys;
extern gms::feature_definition alternator_ttl;
extern gms::feature_definition cdc_block_tablet_merges_for_alternator_streams;

}
