# Copyright 2026-present ScyllaDB

# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

from conan import ConanFile
from conan.tools.cmake import CMakeDeps
from conan.tools.gnu import PkgConfigDeps


def check_conandata(conan_data: dict) -> None:
    """Raise ValueError, naming every problem, unless the contents of conandata.yml are well formed."""
    requirements = conan_data.get("requirements") if isinstance(conan_data, dict) else None
    # "requirements:" with every entry commented out is None, not an empty list.
    if not isinstance(requirements, list):
        raise ValueError('conandata.yml is not well formed: "requirements" must be a list of packages')

    errors = []
    for requirement in requirements:
        if not isinstance(requirement, dict):
            errors.append(f"{requirement}: must be a mapping")
            continue
        for key in ("name", "version", "library"):
            value = requirement.get(key)
            if key == "version" and isinstance(value, (int, float)) and not isinstance(value, bool):
                # YAML reads an unquoted 1.10 as the number 1.1.
                errors.append(f'{requirement}: "version" must be a quoted string, not the number {value}')
            elif not isinstance(value, str) or not value:
                errors.append(f'{requirement}: "{key}" must be a non-empty string')
        options = requirement.get("options")
        if not isinstance(options, dict) or not isinstance(options.get("shared"), bool):
            errors.append(f'{requirement}: "options" must have "shared: true" or "shared: false"')
        if not isinstance(requirement.get("seastar_dependency", False), bool):
            errors.append(f'{requirement}: "seastar_dependency" must be true or false')
    if errors:
        raise ValueError("\n".join(["conandata.yml is not well formed:", *errors]))


class ScyllaBuildDependencies(ConanFile):
    """Build-only C and C++ dependencies for Scylla."""

    settings = "os", "arch", "compiler", "build_type"

    def requirements(self) -> None:
        """Require the packages that conandata.yml lists, with their options."""
        check_conandata(self.conan_data)
        for requirement in self.conan_data["requirements"]:
            self.requires(f"{requirement['name']}/{requirement['version']}", options=requirement["options"])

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
