/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "vector_search/cspann_quantizer.hh"
#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <fmt/format.h>
#include <numbers>
#include <stdexcept>

namespace vector_search::cspann {

namespace {

constexpr uint64_t rotation_seed = 0x5eedc5a44e000001;
constexpr size_t max_split_iterations = 16;
constexpr size_t min_split_side_percent = 33;

struct splitmix64 {
    uint64_t state;

    uint64_t next() {
        state += 0x9e3779b97f4a7c15;
        auto z = state;
        z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9;
        z = (z ^ (z >> 27)) * 0x94d049bb133111eb;
        return z ^ (z >> 31);
    }

    size_t below(size_t n) {
        return next() % n;
    }

    float unit() {
        return float(next() >> 40) / float(1ull << 24);
    }
};

float dot(std::span<const float> a, std::span<const float> b) {
    float sum = 0.0f;
    for (size_t i = 0; i < a.size(); ++i) {
        sum += a[i] * b[i];
    }
    return sum;
}

float norm(std::span<const float> v) {
    return std::sqrt(dot(v, v));
}

float sum_set_bits(std::span<const uint64_t> bits, std::span<const float> values) {
    float sum = 0.0f;
    for (size_t word_idx = 0; word_idx < bits.size(); ++word_idx) {
        auto word = bits[word_idx];
        while (word != 0) {
            sum += values[word_idx * 64 + std::countr_zero(word)];
            word &= word - 1;
        }
    }
    return sum;
}

vector mean(const std::vector<vector>& vectors, const std::vector<bool>* is_right, bool side) {
    vector sum(vectors[0].size(), 0.0f);
    size_t count = 0;
    for (size_t i = 0; i < vectors.size(); ++i) {
        if (is_right && (*is_right)[i] != side) {
            continue;
        }
        for (size_t d = 0; d < sum.size(); ++d) {
            sum[d] += vectors[i][d];
        }
        ++count;
    }
    if (count > 0) {
        for (auto& s : sum) {
            s /= float(count);
        }
    }
    return sum;
}

size_t farthest(const std::vector<vector>& vectors, std::span<const float> from) {
    size_t best = 0;
    float best_distance = -1.0f;
    for (size_t i = 0; i < vectors.size(); ++i) {
        auto distance = l2_squared(vectors[i], from);
        if (distance > best_distance) {
            best = i;
            best_distance = distance;
        }
    }
    return best;
}

struct split_preference {
    float left_minus_right_distance;
    size_t index;

    auto operator<=>(const split_preference&) const = default;
};

std::vector<bool> assign(const std::vector<vector>& vectors, std::span<const float> left, std::span<const float> right) {
    auto count = vectors.size();
    auto min_side = std::max<size_t>(count * min_split_side_percent / 100, 1);
    std::vector<split_preference> by_preference;
    by_preference.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        by_preference.emplace_back(l2_squared(vectors[i], left) - l2_squared(vectors[i], right), i);
    }
    std::ranges::sort(by_preference);
    auto prefers_left = size_t(std::ranges::count_if(by_preference, [](const auto& p) {
        return p.left_minus_right_distance <= 0.0f;
    }));
    auto left_count = std::clamp(prefers_left, min_side, count - min_side);
    std::vector<bool> is_right(count, false);
    for (size_t i = left_count; i < count; ++i) {
        is_right[by_preference[i].index] = true;
    }
    return is_right;
}

} // namespace

quantizer::quantizer(size_t dims, bool normalize)
    : _dims(dims)
    , _normalize(normalize) {
    if (dims < 2) {
        return;
    }
    auto rng = splitmix64{rotation_seed};
    auto count = dims * std::bit_width(dims - 1);
    _rotations.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        auto first = rng.below(dims);
        auto second = rng.below(dims - 1);
        if (second >= first) {
            ++second;
        }
        auto theta = rng.unit() * 2.0f * std::numbers::pi_v<float>;
        _rotations.push_back(givens_rotation{first, second, std::cos(theta), std::sin(theta)});
    }
}

vector quantizer::to_tree_space(std::span<const float> v) const {
    vector out(v.begin(), v.end());
    if (_normalize) {
        auto n = norm(out);
        if (n > 0.0f) {
            for (auto& x : out) {
                x /= n;
            }
        }
    }
    for (const auto& rot : _rotations) {
        auto first = out[rot.first];
        auto second = out[rot.second];
        out[rot.first] = rot.cos * first + rot.sin * second;
        out[rot.second] = -rot.sin * first + rot.cos * second;
    }
    return out;
}

code quantizer::encode(std::span<const float> centroid, std::span<const float> v) const {
    vector residual(_dims);
    for (size_t i = 0; i < _dims; ++i) {
        residual[i] = v[i] - centroid[i];
    }
    auto result = code{.centroid_distance = norm(residual), .bits = std::vector<uint64_t>((_dims + 63) / 64, 0)};
    if (result.centroid_distance > 0.0f) {
        float abs_sum = 0.0f;
        for (size_t i = 0; i < _dims; ++i) {
            auto x = residual[i] / result.centroid_distance;
            if (x > 0.0f) {
                result.bits[i / 64] |= uint64_t(1) << (i % 64);
            }
            abs_sum += std::abs(x);
        }
        auto quantized_dot = abs_sum / std::sqrt(float(_dims));
        if (quantized_dot > 0.0f) {
            result.inv_dot = 1.0f / quantized_dot;
        }
    }
    return result;
}

std::vector<estimate> quantizer::estimate_all(std::span<const float> centroid, std::span<const float> query, std::span<const code> codes) const {
    vector unit(_dims);
    for (size_t i = 0; i < _dims; ++i) {
        unit[i] = query[i] - centroid[i];
    }
    auto query_distance = norm(unit);
    if (query_distance > 0.0f) {
        for (auto& x : unit) {
            x /= query_distance;
        }
    }
    float unit_sum = 0.0f;
    for (auto x : unit) {
        unit_sum += x;
    }
    auto sqrt_dims = std::sqrt(float(_dims));

    std::vector<estimate> result;
    result.reserve(codes.size());
    for (const auto& c : codes) {
        auto estimator = (2.0f * sum_set_bits(c.bits, unit) - unit_sum) / sqrt_dims * c.inv_dot;
        auto multiplier = c.centroid_distance * query_distance;
        auto distance = c.centroid_distance * c.centroid_distance + query_distance * query_distance - 2.0f * multiplier * estimator;
        result.push_back(estimate{std::max(distance, 0.0f), 2.0f * multiplier / sqrt_dims});
    }
    return result;
}

float l2_squared(std::span<const float> a, std::span<const float> b) {
    float sum = 0.0f;
    for (size_t i = 0; i < a.size(); ++i) {
        auto d = a[i] - b[i];
        sum += d * d;
    }
    return sum;
}

bytes code_to_bytes(const code& c) {
    bytes out(bytes::initialized_later{}, 8 + c.bits.size() * 8);
    std::memcpy(out.data(), &c.centroid_distance, 4);
    std::memcpy(out.data() + 4, &c.inv_dot, 4);
    std::memcpy(out.data() + 8, c.bits.data(), c.bits.size() * 8);
    return out;
}

code code_from_bytes(bytes_view b) {
    if (b.size() < 8 || (b.size() - 8) % 8 != 0) {
        throw std::runtime_error(fmt::format("cspann: invalid code length {}", b.size()));
    }
    code c;
    std::memcpy(&c.centroid_distance, b.data(), 4);
    std::memcpy(&c.inv_dot, b.data() + 4, 4);
    c.bits.resize((b.size() - 8) / 8);
    std::memcpy(c.bits.data(), b.data() + 8, b.size() - 8);
    return c;
}

bytes vector_to_bytes(std::span<const float> v) {
    bytes out(bytes::initialized_later{}, v.size() * 4);
    std::memcpy(out.data(), v.data(), v.size() * 4);
    return out;
}

vector vector_from_bytes(bytes_view b) {
    if (b.size() % 4 != 0) {
        throw std::runtime_error(fmt::format("cspann: invalid vector length {}", b.size()));
    }
    vector v(b.size() / 4);
    std::memcpy(v.data(), b.data(), b.size());
    return v;
}

split_result split(const std::vector<vector>& vectors) {
    auto center = mean(vectors, nullptr, false);
    auto left_seed = farthest(vectors, center);
    auto right_seed = farthest(vectors, vectors[left_seed]);
    auto is_right = assign(vectors, vectors[left_seed], vectors[right_seed]);
    for (size_t i = 0; i < max_split_iterations; ++i) {
        auto next = assign(vectors, mean(vectors, &is_right, false), mean(vectors, &is_right, true));
        if (next == is_right) {
            break;
        }
        is_right = std::move(next);
    }
    return split_result{mean(vectors, &is_right, false), mean(vectors, &is_right, true), std::move(is_right)};
}

} // namespace vector_search::cspann
