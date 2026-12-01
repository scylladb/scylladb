# Copyright 2026-present ScyllaDB

# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

from conan import ConanFile
from conan.tools.cmake import CMakeDeps
from conan.tools.gnu import PkgConfigDeps


class ScyllaBuildDependencies(ConanFile):
    """Build-only C and C++ dependencies for Scylla."""

    settings = "os", "arch", "compiler", "build_type"

    # configure.py --no-conan uses the system's versions of these libraries
    # instead: when adding or removing a package here, also update the list
    # in configure.py.
    requires = (
        # TODO: remove the comment when actual library will be used
        # "clock-bound/3.0.0-rc.0",
        "c-ares/1.34.9",
        "libdeflate/1.25",
        "xxhash/0.8.4",
    )

    default_options = {
        # TODO: remove the comment when actual library will be used
        # "clock-bound/*:shared": True,
        "c-ares/*:shared": True,
        "c-ares/*:tools": False,
        "libdeflate/*:shared": True,
        "xxhash/*:shared": True,
    }

    def generate(self) -> None:
        """Generate metadata for Scylla's selected build system."""
        generator = self.conf.get("user.scylla:generator", default="pkg-config")
        if generator == "cmake":
            cmake_deps = CMakeDeps(self)
            cmake_deps.configuration = self.conf.get(
                "user.scylla:cmake-configuration",
                default=str(self.settings.build_type),
            )
            cmake_deps.generate()
        else:
            pkg_config = PkgConfigDeps(self)
            pkg_config.generate()
