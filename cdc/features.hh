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

// The cluster features of the cdc component.
// Each is defined in the source file that uses it, and listed in
// gms/feature_service.cc - see gms::feature_definition.
namespace cdc::features {

extern gms::feature_definition cdc_with_tablets;

}
