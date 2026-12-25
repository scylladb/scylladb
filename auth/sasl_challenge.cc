/*
 * Copyright (C) 2019-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

#include "auth/sasl_challenge.hh"

#include "bytes.hh"
#include "exceptions/exceptions.hh"

namespace auth {

/**
 * SASL PLAIN mechanism specifies that credentials are encoded in a
 * sequence of UTF-8 bytes, delimited by 0 (US-ASCII NUL).
 * The form is : authzId<NUL>authnId<NUL>password. A <NUL> at the end is accepted too, as it always was.
 * authzId is optional, and in fact we don't care about it here as we'll
 * set the authzId to match the authnId (that is, there is no concept of
 * a user being authorized to act on behalf of another).
 *
 * @param bytes encoded credentials string sent by the client
 * @return map containing the username/password pairs in the form an IAuthenticator
 * would expect
 * @throws javax.security.sasl.SaslException
 */
bytes plain_sasl_challenge::evaluate_response(bytes_view client_response) {
    // Set first, so that get_username() works whatever is thrown below.
    _username = "";
    _password.reset();

    const auto view = to_string_view(client_response);
    const auto username_pos = view.find('\0') + 1;
    const auto username_end = view.find('\0', username_pos);
    if (username_pos == 0 || username_end == std::string_view::npos) {
        throw exceptions::authentication_exception("Authentication ID must not be null");
    }
    const auto username = view.substr(username_pos, username_end - username_pos);
    auto password = view.substr(username_end + 1);
    if (password.ends_with('\0')) {
        password.remove_suffix(1);
    }
    // Set it even if the login is refused below, because the audit needs it. But not for
    // "user NUL password NUL", which lacks the first NUL: the name would be the password.
    if (password.find_first_not_of('\0') != std::string_view::npos || username_pos == 1) {
        _username = sstring(username);
    }
    if (username.empty()) {
        throw exceptions::authentication_exception("Authentication ID must not be null");
    }
    // A NUL would end the password early when it is hashed.
    if (password.empty() || password.contains('\0')) {
        throw exceptions::authentication_exception("Password must not be null or contain a NUL character");
    }

    _password = sstring(password);
    return {};
}

bool plain_sasl_challenge::is_complete() const {
    return _username && _password;
}

future<authenticated_user> plain_sasl_challenge::get_authenticated_user() const {
    if (!_username || !_password) {
        throw std::logic_error("plain_sasl_challenge::get_authenticated_user() called without credentials");
    }
    return _when_complete(*_username, *_password);
}

const sstring& plain_sasl_challenge::get_username() const {
    if (!_username) {
        throw std::logic_error("plain_sasl_challenge::get_username() called without username");
    }
    return *_username;
}

}
