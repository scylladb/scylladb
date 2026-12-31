# Copyright 2026-present ScyllaDB
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

"""Conan arguments for the packages in conandata.yml, for configure.py and the scripts that run Conan."""

# The C++ standard to resolve the packages for, whatever the compiler's default.
# Recipes may choose options by it: Boost includes Cobalt only from C++20 on. The
# binary of such a package, and of all that depend on it, would otherwise fit
# only compilers with the same default.
CONAN_CPPSTD_ARGUMENT = '--settings:host=compiler.cppstd=gnu20'


def conan_package_arguments(requirements: list[dict]) -> list[str]:
    """Return the Conan arguments that set the settings and conf of single packages, from conandata.yml."""
    arguments = []
    for requirement in requirements:
        for key, value in requirement.get('settings', {}).items():
            arguments.append(f'--settings:host={requirement["name"]}/*:{key}={value}')
        for key, value in requirement.get('conf', {}).items():
            # Conan parses a conf value as a Python literal.
            value = repr(value) if isinstance(value, list) else value
            arguments.append(f'--conf:host={requirement["name"]}/*:{key}={value}')
    return arguments
