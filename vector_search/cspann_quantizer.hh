/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "bytes.hh"
#include <cstdint>
#include <span>
#include <vector>

namespace vector_search::cspann {

using vector = std::vector<float>;

/// RaBitQ 1-bit code of a vector relative to the centroid of its partition.
struct code {
    float centroid_distance = 0.0f;
    float inv_dot = 0.0f;
    std::vector<uint64_t> bits;
};

/// Estimated squared L2 distance between a query and an encoded vector.
struct estimate {
    float distance;
    float error_bound;
};

/// Maps vectors into the tree space (normalized for cosine, randomly rotated)
/// and encodes and estimates them with RaBitQ.
class quantizer {
    struct givens_rotation {
        size_t first;
        size_t second;
        float cos;
        float sin;
    };

    size_t _dims;
    bool _normalize;
    std::vector<givens_rotation> _rotations;

public:
    quantizer(size_t dims, bool normalize);

    size_t dims() const {
        return _dims;
    }

    vector to_tree_space(std::span<const float> v) const;
    code encode(std::span<const float> centroid, std::span<const float> v) const;
    std::vector<estimate> estimate_all(std::span<const float> centroid, std::span<const float> query, std::span<const code> codes) const;
};

float l2_squared(std::span<const float> a, std::span<const float> b);

bytes code_to_bytes(const code& c);
code code_from_bytes(bytes_view b);
bytes vector_to_bytes(std::span<const float> v);
vector vector_from_bytes(bytes_view b);

/// Two-means split of the vectors of one partition.
struct split_result {
    vector left;
    vector right;
    std::vector<bool> is_right;
};

split_result split(const std::vector<vector>& vectors);

} // namespace vector_search::cspann
