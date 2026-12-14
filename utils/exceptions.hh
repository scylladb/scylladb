/*
 * Copyright 2016-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

// for checking __GLIBCXX__
#include <version>

#include <seastar/core/align.hh>

#include <functional>
#include <optional>
#include <system_error>
#include <type_traits>

namespace utils::internal {

// Whether try_catch() and make_nested_exception_ptr() can inspect and build
// exception_ptrs without throwing; they then do so unless asked not to.
#if defined(__GLIBCXX__) && (defined(__x86_64__) || defined(__aarch64__))
inline constexpr bool optimized_exception_handling_available = true;
#else
#warning "Fast implementation of some of the exception handling routines is not available for this platform. Expect poor exception handling performance."
inline constexpr bool optimized_exception_handling_available = false;
#endif

} // namespace utils::internal

namespace seastar { class logger; }

typedef std::function<bool (const std::system_error &)> system_error_lambda_t;

bool check_exception(system_error_lambda_t f);
bool is_system_error_errno(int err_no);
bool is_timeout_exception(std::exception_ptr e);

class storage_io_error : public std::exception {
private:
    std::error_code _code;
    std::string _what;
public:
    storage_io_error(std::error_code c, std::string s) noexcept
        : _code(std::move(c))
        , _what(std::move(s))
    { }

    storage_io_error(int err, std::string s) noexcept
        : storage_io_error(std::error_code(err, std::system_category()), std::move(s))
    { }

    storage_io_error(std::system_error& e) noexcept
        : storage_io_error(e.code(), std::string("Storage I/O error: ") + std::to_string(e.code().value()) + ": " + e.what())
    { }

    virtual const char* what() const noexcept override {
        return _what.c_str();
    }

    const std::error_code& code() const noexcept { return _code; }
};

// Rethrow exception if not null
//
// Helps with the common coroutine exception-handling idiom:
//
//  std::exception_ptr ex;
//  try {
//      ...
//  } catch (...) {
//      ex = std::current_exception();
//  }
//
//  // release resource(s)
//  maybe_rethrow_exception(std::move(ex));
//
//  return result;
//
inline void maybe_rethrow_exception(std::exception_ptr ex) {
    if (ex) {
        std::rethrow_exception(std::move(ex));
    }
}

namespace utils::internal {

// Defined only where optimized_exception_handling_available.
void* try_catch_dynamic(std::exception_ptr& eptr, const std::type_info* catch_type) noexcept;

using default_nested_exception_type = std::runtime_error;

template<typename Ex>
class nested_exception : public Ex, public std::nested_exception {
private:
    void set_nested_exception(std::exception_ptr nested_eptr) {
        // Hack: libstdc++'s std::nested_exception has just one field
        // which is a std::exception_ptr. It is initialized
        // to std::current_exception on its construction, but we override
        // it here.
        auto* nex = dynamic_cast<std::nested_exception*>(this);

        // std::nested_exception is virtual without any base classes,
        // so according to the ABI we just need to skip the vtable pointer
        // and align
        auto* nptr = reinterpret_cast<std::exception_ptr*>(
                seastar::align_up(
                        reinterpret_cast<char*>(nex) + sizeof(void*),
                        alignof(std::nested_exception)));
        *nptr = std::move(nested_eptr);
    }

public:
    explicit nested_exception(const Ex& ex, std::exception_ptr&& nested_eptr)
            : Ex(ex) {
        set_nested_exception(std::move(nested_eptr));
    }

    explicit nested_exception(Ex&& ex, std::exception&& nested_eptr)
            : Ex(std::move(ex)) {
        set_nested_exception(std::move(nested_eptr));
    }
};

} // utils::internal

/// If the exception_ptr holds an exception which would match on a `catch (T&)`
/// clause, returns a pointer to it. Otherwise, returns `nullptr`.
///
/// The exception behind the pointer is valid as long as the exception
/// behind the exception_ptr is valid.
///
/// \tparam optimized whether to avoid rethrowing the exception; tests
///         pass false to exercise the portable implementation.
template<typename T, bool optimized = utils::internal::optimized_exception_handling_available>
inline T* try_catch(std::exception_ptr& eptr) noexcept {
    static_assert(!std::is_pointer_v<T>, "catching pointers is not supported");
    static_assert(!std::is_lvalue_reference_v<T> && !std::is_rvalue_reference_v<T>,
            "T must not be a reference");
    static_assert(!optimized || utils::internal::optimized_exception_handling_available);

    if constexpr (optimized) {
        void* opt_ptr = utils::internal::try_catch_dynamic(eptr, &typeid(std::remove_const_t<T>));
        return reinterpret_cast<T*>(opt_ptr);
    } else {
        try {
            std::rethrow_exception(eptr);
        } catch (T& t) {
            return &t;
        } catch (...) {
        }
        return nullptr;
    }
}

/// The same as try_catch, but also unwraps if the exception was nested.
template <typename TException, bool optimized = utils::internal::optimized_exception_handling_available>
inline TException* try_catch_nested(std::exception_ptr& eptr) noexcept {
    // Check if we got the exception we were looking for in the upper level.
    auto* non_nested = try_catch<TException, optimized>(eptr);
    if (non_nested) {
        return non_nested;
    }

    // Go through all the wrapped levels until we find the requested exception.
    std::exception_ptr parent_eptr = eptr;
    std::exception_ptr nested_eptr;
    std::nested_exception* nested{nullptr};
    while (parent_eptr && (nested = try_catch<std::nested_exception, optimized>(parent_eptr)) && (nested_eptr = nested->nested_ptr())) {
        auto* res = try_catch<TException, optimized>(nested_eptr);
        if (res) {
            return res;
        }
        parent_eptr = nested_eptr;
    }
    return nullptr;
}

/// Analogous to std::throw_with_nested, but instead of capturing the currently
/// thrown exception, takes the exception to be nested inside as an argument,
/// and does not throw the new exception but rather returns it.
template<bool optimized = utils::internal::optimized_exception_handling_available, typename Ex>
inline std::exception_ptr make_nested_exception_ptr(Ex&& ex, std::exception_ptr nested) {
    using ExDecayed = std::decay_t<Ex>;

    static_assert(std::is_copy_constructible_v<ExDecayed> && std::is_move_constructible_v<ExDecayed>,
            "make_nested_exception_ptr argument must be CopyConstructible");
    static_assert(!optimized || utils::internal::optimized_exception_handling_available);

    if constexpr (optimized) {
        // std::rethrow_with_nested wraps the exception type if and only if
        // it is a non-final non-union class type
        // and is neither std::nested_exception nor derived from it.
        // Ref: https://en.cppreference.com/w/cpp/error/throw_with_nested
        constexpr bool wrap = std::is_class_v<ExDecayed>
                && !std::is_final_v<ExDecayed>
                && !std::is_base_of_v<std::nested_exception, ExDecayed>;

        if constexpr (wrap) {
            return std::make_exception_ptr(utils::internal::nested_exception<ExDecayed>(
                    std::forward<Ex>(ex), std::move(nested)));
        } else {
            return std::make_exception_ptr<Ex>(std::forward<Ex>(ex));
        }
    } else {
        try {
            std::rethrow_exception(std::move(nested));
        } catch (...) {
            try {
                std::throw_with_nested(std::forward<Ex>(ex));
            } catch (...) {
                return std::current_exception();
            }
        }
    }
}

namespace exception::internal {
template <typename F>
struct lambda_arg;

template <typename R, typename C, typename Arg>
struct lambda_arg<R (C::*)(Arg) const> {
    using type = Arg;
};

template <typename F>
using lambda_arg_t = std::remove_cvref_t<typename lambda_arg<decltype(&F::operator())>::type>;
} // namespace exception::internal

// dispatch_exception: unwraps nested exceptions (if any) and applies handlers
// The dispatcher gets as input the exception_ptr to process, a default handler
// to call if no other handler matches, and a variadic list of TypedHandlers.
// All handlers (including the default one) must return the same type R.

template <typename R, typename DefaultHandler, typename... Handlers>
    requires std::is_same_v<R, std::invoke_result_t<DefaultHandler, std::exception_ptr, std::string&&>> &&
             (std::is_same_v<R, std::invoke_result_t<Handlers, const exception::internal::lambda_arg_t<Handlers>&>> && ...)
R dispatch_exception(std::exception_ptr eptr, DefaultHandler&& default_handler, Handlers&&... handlers) {
    std::string original_message;

    while (eptr) {
        try {
            std::rethrow_exception(eptr);

        } catch (const std::exception& e) {
            if (original_message.empty()) {
                original_message = e.what();
            }

            std::optional<R> result;

            (
                [&] {
                    using F = std::decay_t<Handlers>;
                    using Arg = exception::internal::lambda_arg_t<F>;

                    if constexpr (std::is_base_of_v<std::exception, Arg>) {
                        if (!result) {
                            if (auto* casted = dynamic_cast<const Arg*>(&e)) {
                                result = handlers(*casted);
                            }
                        }
                    }
                }(),
                ...);


            if (result) {
                return *result;
            }

            // Try to unwrap nested exception
            try {
                std::rethrow_if_nested(e);
            } catch (...) {
                eptr = std::current_exception();
                continue;
            }

            return default_handler(eptr, std::move(original_message));
        } catch (...) {
            return default_handler(eptr, std::move(original_message));
        }
    }

    return default_handler(eptr, std::move(original_message));
}
