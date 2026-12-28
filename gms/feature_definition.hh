/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstddef>
#include <string_view>

namespace gms {

class feature_service;

/// The definition of one cluster feature: its name, and its index - its
/// position in the list of all the cluster features.
///
/// A definition holds no state. Whether the feature is enabled, and the
/// listeners waiting for it to be enabled, are the feature's value: a
/// gms::feature, kept in a feature_service, which holds the values of all the
/// definitions in an array indexed by index().
///
/// A feature is defined, and listed, in the features.hh header of the
/// component that uses it, in a "features" namespace inside the component's
/// namespace, for example in alternator/features.hh:
///
///     namespace alternator::features {
///     inline constinit gms::feature_definition alternator_ttl{"ALTERNATOR_TTL"};
///     inline constexpr gms::feature_definition* all[] = {
///         &alternator_ttl,
///     };
///     }
///
/// Code gets the feature's value with
/// feature_service[alternator::features::alternator_ttl].
/// all_cluster_features() in init.cc collects the "all" lists of all the
/// components, and every feature_service is constructed with that list; a
/// feature's position in it is its index. So gms doesn't depend on the
/// components, and adding a feature only needs recompiling the files that
/// include its component's features.hh. A feature that is missing from its
/// component's list is an internal error when it is first checked.
///
/// A definition isn't const only because feature_service assigns its index.
class feature_definition {
    std::string_view _name;
    size_t _index = unassigned_index;
    friend class feature_service;
public:
    static constexpr size_t unassigned_index = size_t(-1);
    explicit constexpr feature_definition(std::string_view name) noexcept : _name(name) {}
    feature_definition(const feature_definition&) = delete;
    feature_definition& operator=(const feature_definition&) = delete;
    std::string_view name() const noexcept {
        return _name;
    }
    // The position of this feature in the list of all the cluster features,
    // or unassigned_index if it is missing from the list.
    size_t index() const noexcept {
        return _index;
    }
};

} // namespace gms
