/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <variant>
#include <seastar/core/coroutine.hh>

#include "mutation/frozen_mutation.hh"
#include "mutation/mutation_fragment_stream_validator.hh"
#include "readers/mutation_fragment_v1_stream.hh"
#include "readers/mutation_reader.hh"
#include "streaming/stream_mutation_fragments_cmd.hh"
#include "utils/overloaded_functor.hh"

namespace streaming {

// Reads the fragments to send with STREAM_MUTATION_FRAGMENTS from a reader,
// frozen in the format of the stream.
class stream_mutation_fragments_reader {
public:
    struct frozen_fragment {
        frozen_mutation_fragment fragment;
        // The token of the partition the fragment starts, if it starts one.
        std::optional<dht::token> partition_start_token;
    };
private:
    schema_ptr _schema;
    std::variant<mutation_fragment_v1_stream, mutation_reader> _reader;
    std::optional<mutation_fragment_stream_validator> _validator;

    template <typename Kind>
    static void on_invalid_fragment(const mutation_fragment_stream_validator& validator, Kind kind) {
        throw std::runtime_error(fmt::format("Stream reader mutation_fragment validator failed, previous={}, current={}",
                validator.previous_mutation_fragment_kind(), kind));
    }
    void on_end_of_stream() {
        if (_validator && !_validator->on_end_of_stream()) {
            throw std::runtime_error(fmt::format("Stream reader mutation_fragment validator failed on end_of_stream, previous={}, current=end_of_stream",
                    _validator->previous_mutation_fragment_kind()));
        }
    }
    future<std::optional<frozen_fragment>> read_v1(mutation_fragment_v1_stream& reader) {
        auto mf = co_await reader();
        if (!mf) {
            on_end_of_stream();
            co_return std::nullopt;
        }
        if (_validator && !(*_validator)(mf->mutation_fragment_kind())) {
            on_invalid_fragment(*_validator, mf->mutation_fragment_kind());
        }
        std::optional<dht::token> token;
        if (mf->is_partition_start()) {
            token = mf->as_partition_start().key().token();
        }
        co_return frozen_fragment{freeze(*_schema, *mf), std::move(token)};
    }
    future<std::optional<frozen_fragment>> read_v2(mutation_reader& reader) {
        auto mf = co_await reader();
        if (!mf) {
            on_end_of_stream();
            co_return std::nullopt;
        }
        if (_validator && !(*_validator)(mf->mutation_fragment_kind(), std::nullopt)) {
            on_invalid_fragment(*_validator, mf->mutation_fragment_kind());
        }
        std::optional<dht::token> token;
        if (mf->is_partition_start()) {
            token = mf->as_partition_start().key().token();
        } else if (mf->is_full_partition()) {
            token = mf->as_full_partition().key().token();
        }
        co_return frozen_fragment{frozen_mutation_fragment(freeze(*_schema, *mf).representation()), std::move(token)};
    }
    static std::variant<mutation_fragment_v1_stream, mutation_reader> make_reader(mutation_reader reader, stream_mutation_fragments_format format) {
        if (format == stream_mutation_fragments_format::v2) {
            return std::move(reader);
        }
        return mutation_fragment_v1_stream(std::move(reader));
    }
public:
    // With `validate`, the kinds of the fragments are validated, and an
    // exception is thrown if they don't form a valid stream.
    stream_mutation_fragments_reader(mutation_reader reader, stream_mutation_fragments_format format, bool validate = false)
        : _schema(reader.schema())
        , _reader(make_reader(std::move(reader), format))
    {
        if (validate) {
            _validator.emplace(*_schema);
        }
    }

    const schema_ptr& schema() const noexcept { return _schema; }

    // Returns the next fragment, or std::nullopt at the end of the stream.
    future<std::optional<frozen_fragment>> operator()() {
        return std::visit(overloaded_functor{
            [this] (mutation_fragment_v1_stream& reader) { return read_v1(reader); },
            [this] (mutation_reader& reader) { return read_v2(reader); },
        }, _reader);
    }

    future<bool> has_more_fragments() {
        return std::visit(overloaded_functor{
            [] (mutation_fragment_v1_stream& reader) { return reader.has_more_fragments(); },
            [] (mutation_reader& reader) { return reader.peek().then([] (mutation_fragment_v2* mf) { return mf != nullptr; }); },
        }, _reader);
    }

    future<> close() noexcept {
        return std::visit([] (auto& reader) { return reader.close(); }, _reader);
    }
};

}
