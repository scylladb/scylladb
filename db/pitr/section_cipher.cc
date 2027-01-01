/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/section_cipher.hh"

#include <memory>
#include <stdexcept>

#include <fmt/format.h>
#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/params.h>
#include <openssl/rand.h>

#include <seastar/core/byteorder.hh>

#include "seastarx.hh"

namespace db::pitr {

namespace {

constexpr std::string_view key_name = "scylla pitr archive section v1";

// The first 4 bytes of the nonce. The other 8 are the number of the block.
enum class nonce_type : uint32_t {
    block = 0,
    description = 1,
};

using nonce = std::array<uint8_t, 12>;

nonce make_nonce(nonce_type type, uint64_t number) {
    nonce ret;
    auto* p = reinterpret_cast<char*>(ret.data());
    write_le<uint32_t>(p, uint32_t(type));
    write_le<uint64_t>(p + sizeof(uint32_t), number);
    return ret;
}

void check_openssl(bool ok, std::string_view what) {
    if (!ok) {
        char buf[256];
        ERR_error_string_n(ERR_get_error(), buf, sizeof(buf));
        ERR_clear_error();
        throw std::runtime_error(fmt::format("{} failed: {}", what, buf));
    }
}

const uint8_t* data_of(std::string_view s) {
    return reinterpret_cast<const uint8_t*>(s.data());
}

std::string_view to_string_view(bytes_view b) {
    return {reinterpret_cast<const char*>(b.data()), b.size()};
}

template <auto Free>
struct deleter {
    void operator()(auto* p) const noexcept { Free(p); }
};

// Freeing it also wipes the key that it has.
using cipher_context = std::unique_ptr<EVP_CIPHER_CTX, deleter<EVP_CIPHER_CTX_free>>;

cipher_context make_context(const std::array<uint8_t, 32>& key, const nonce& n, std::string_view header, bool encrypt) {
    cipher_context ctx(EVP_CIPHER_CTX_new());
    check_openssl(ctx != nullptr, "Creating a cipher context");
    // The default size of the nonce is 12 bytes.
    check_openssl(EVP_CipherInit_ex(ctx.get(), EVP_aes_256_gcm(), nullptr, key.data(), n.data(), encrypt), "Initializing AES-GCM");
    int size = 0;
    check_openssl(EVP_CipherUpdate(ctx.get(), nullptr, &size, data_of(header), int(header.size())), "AES-GCM");
    return ctx;
}

void encrypt(const std::array<uint8_t, 32>& key, const nonce& n, std::string_view header, uint8_t* data, size_t size, uint8_t* tag) {
    const auto ctx = make_context(key, n, header, true);
    int n_out = 0;
    if (size) {
        check_openssl(EVP_CipherUpdate(ctx.get(), data, &n_out, data, int(size)), "AES-GCM encryption");
    }
    check_openssl(EVP_CipherFinal_ex(ctx.get(), data + n_out, &n_out), "AES-GCM encryption");
    check_openssl(EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_GET_TAG, int(section_cipher::tag_size), tag), "AES-GCM encryption");
}

bool decrypt(const std::array<uint8_t, 32>& key, const nonce& n, std::string_view header, uint8_t* data, size_t size, const uint8_t* tag) {
    const auto ctx = make_context(key, n, header, false);
    int n_out = 0;
    if (size) {
        check_openssl(EVP_CipherUpdate(ctx.get(), data, &n_out, data, int(size)), "AES-GCM decryption");
    }
    check_openssl(EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_SET_TAG, int(section_cipher::tag_size), const_cast<uint8_t*>(tag)), "AES-GCM decryption");
    // This is what checks the tag.
    const bool ok = EVP_CipherFinal_ex(ctx.get(), data + n_out, &n_out) > 0;
    ERR_clear_error();
    return ok;
}

}

std::array<uint8_t, 32> derive_key(bytes_view table_key, bytes_view salt, std::string_view name) {
    const std::unique_ptr<EVP_KDF, deleter<EVP_KDF_free>> kdf(EVP_KDF_fetch(nullptr, "HKDF", nullptr));
    check_openssl(kdf != nullptr, "Finding HKDF");
    const std::unique_ptr<EVP_KDF_CTX, deleter<EVP_KDF_CTX_free>> ctx(EVP_KDF_CTX_new(kdf.get()));
    check_openssl(ctx != nullptr, "Creating an HKDF context");
    // OpenSSL only reads these, although they aren't const.
    auto octets = [] (const char* name, std::string_view value) {
        return OSSL_PARAM_construct_octet_string(name, const_cast<char*>(value.data()), value.size());
    };
    char digest[] = "SHA256";
    const OSSL_PARAM params[] = {
        OSSL_PARAM_construct_utf8_string(OSSL_KDF_PARAM_DIGEST, digest, 0),
        octets(OSSL_KDF_PARAM_KEY, to_string_view(table_key)),
        octets(OSSL_KDF_PARAM_SALT, to_string_view(salt)),
        octets(OSSL_KDF_PARAM_INFO, name),
        OSSL_PARAM_construct_end(),
    };
    std::array<uint8_t, 32> ret;
    check_openssl(EVP_KDF_derive(ctx.get(), ret.data(), ret.size(), params) > 0, "HKDF");
    return ret;
}

section_cipher::section_cipher(bytes_view table_key, bytes_view salt) {
    if (table_key.empty() || salt.size() != salt_size) {
        throw std::invalid_argument(fmt::format("wrong size of a key or a salt: {} and {} bytes", table_key.size(), salt.size()));
    }
    _key = derive_key(table_key, salt, key_name);
}

section_cipher::~section_cipher() {
    OPENSSL_cleanse(_key.data(), _key.size());
}

bytes section_cipher::random_salt() {
    bytes ret(bytes::initialized_later(), salt_size);
    check_openssl(RAND_bytes(reinterpret_cast<uint8_t*>(ret.data()), int(ret.size())) > 0, "Generating random bytes");
    return ret;
}

void section_cipher::encrypt_block(uint64_t number, std::string_view header, char* data, size_t size) const {
    auto* p = reinterpret_cast<uint8_t*>(data);
    encrypt(_key, make_nonce(nonce_type::block, number), header, p, size, p + size);
}

bool section_cipher::decrypt_block(uint64_t number, std::string_view header, char* data, size_t size) const {
    auto* p = reinterpret_cast<uint8_t*>(data);
    return decrypt(_key, make_nonce(nonce_type::block, number), header, p, size, p + size);
}

bytes section_cipher::sign_description(bytes_view description) const {
    bytes tag(bytes::initialized_later(), tag_size);
    uint8_t nothing[1];
    encrypt(_key, make_nonce(nonce_type::description, 0), to_string_view(description), nothing, 0, reinterpret_cast<uint8_t*>(tag.data()));
    return tag;
}

bool section_cipher::check_description(bytes_view description, bytes_view tag) const {
    uint8_t nothing[1];
    return tag.size() == tag_size
            && decrypt(_key, make_nonce(nonce_type::description, 0), to_string_view(description), nothing, 0, reinterpret_cast<const uint8_t*>(tag.data()));
}

}
