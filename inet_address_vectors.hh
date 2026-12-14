/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once
import std.compat;
import gms.inet_address;
import locator.host_id;
import utils.containers;

using inet_address_vector_replica_set = utils::small_vector<gms::inet_address, 3>;

using inet_address_vector_topology_change = utils::small_vector<gms::inet_address, 1>;

using host_id_vector_replica_set = utils::small_vector<locator::host_id, 3>;

using host_id_vector_topology_change = utils::small_vector<locator::host_id, 1>;

template <typename T>
concept HostIdVector =
    std::same_as<std::remove_cvref_t<T>, host_id_vector_replica_set> ||
    std::same_as<std::remove_cvref_t<T>, host_id_vector_topology_change>;
