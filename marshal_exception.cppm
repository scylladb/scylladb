/*
 * Copyright (C) 2017-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

export module scylla:marshal_exception;

import :seastarx;

export {

class marshal_exception : public std::exception {
    sstring _why;
public:
    marshal_exception() = delete;
    marshal_exception(sstring why) : _why(sstring("marshaling error: ") + why) {}
    virtual const char* what() const noexcept override { return _why.c_str(); }
};

} // export

// Speed up compilation of code using throw_with_backtrace<marshal_exception,
// sstring> by compiling it only once (in types.cc), and elsewhere say that
// it is extern and not compile it again. The seastar module exports
// throw_with_backtrace through a using-declaration, which an explicit
// instantiation cannot name, so redeclare it, as seastar declares it:
// attached to the global module.
extern "C++" {
namespace seastar {
template <class Exc, typename... Args> [[noreturn]] void throw_with_backtrace(Args&&... args);
}
}
extern template void seastar::throw_with_backtrace<marshal_exception, sstring>(sstring&&);
