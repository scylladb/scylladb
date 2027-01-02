/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

#include "bytes.hh"

/// The encryption of one section of an archive object (see archive_format.hh):
/// the writes of one table that is encrypted at rest.
///
/// The sstables' encryption isn't good enough for this. The same key encrypts
/// many small sections, perhaps with the same beginning, and sstables would
/// encrypt equal data in the same way. Also, it doesn't notice a wrong key or
/// data that was changed.
///
/// So each section is encrypted with a key of its own, derived from the table's
/// key and a random salt with HKDF-SHA256. Since this key isn't used anywhere
/// else, the blocks of the section can simply be numbered, and the number is
/// the nonce of AES-256-GCM, which also authenticates the data.
namespace db::pitr {

/// A key made from a table's key and the salt with HKDF-SHA256. Each use of the
/// table's key has another `name`, so that their keys have nothing in common.
std::array<uint8_t, 32> derive_key(bytes_view table_key, bytes_view salt, std::string_view name);

class section_cipher {
public:
    static constexpr size_t salt_size = 32;
    // What encrypt_block() adds to the size of a block.
    static constexpr size_t tag_size = 16;
private:
    std::array<uint8_t, 32> _key;
public:
    /// `table_key` can be of any cipher. The same salt must never be used for
    /// two sections.
    section_cipher(bytes_view table_key, bytes_view salt);
    ~section_cipher();
    section_cipher(const section_cipher&) = default;
    section_cipher& operator=(const section_cipher&) = default;

    static bytes random_salt();

    /// Encrypts `size` bytes in place, and writes the tag after them. `number`
    /// must be different in each block of the section. `header` is not
    /// encrypted, but decrypt_block() fails if it was changed.
    void encrypt_block(uint64_t number, std::string_view header, char* data, size_t size) const;

    /// Decrypts `size` bytes in place, and checks the tag after them. Returns
    /// false if the key is wrong or anything was changed. Then the data must
    /// not be used.
    [[nodiscard]] bool decrypt_block(uint64_t number, std::string_view header, char* data, size_t size) const;

    /// A tag that authenticates the description of the section, which isn't
    /// encrypted. Used only once for each section.
    bytes sign_description(bytes_view description) const;
    [[nodiscard]] bool check_description(bytes_view description, bytes_view tag) const;
};

}
