# Copyright 2026-present ScyllaDB

# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

from conan import ConanFile
from conan.errors import ConanInvalidConfiguration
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
        # A package without a "library" is header-only: it has nothing to link,
        # and so no "shared" option. generate() checks it with Conan.
        header_only = "library" not in requirement
        for key in ("name", "version") if header_only else ("name", "version", "library"):
            value = requirement.get(key)
            if key == "version" and isinstance(value, (int, float)) and not isinstance(value, bool):
                # YAML reads an unquoted 1.10 as the number 1.1.
                errors.append(f'{requirement}: "version" must be a quoted string, not the number {value}')
            elif not isinstance(value, str) or not value:
                errors.append(f'{requirement}: "{key}" must be a non-empty string')
        options = requirement.get("options")
        if not header_only and (not isinstance(options, dict) or not isinstance(options.get("shared"), bool)):
            errors.append(f'{requirement}: "options" must have "shared: true" or "shared: false"')
        dependency_options = requirement.get("dependency_options", {})
        if not isinstance(dependency_options, dict) or not all(
                isinstance(package, str) and isinstance(values, dict) for package, values in dependency_options.items()):
            errors.append(f'{requirement}: "dependency_options" must map package names to their options')
        for key in ("seastar_dependency", "test_dependency"):
            if not isinstance(requirement.get(key, False), bool):
                errors.append(f'{requirement}: "{key}" must be true or false')
        if requirement.get("seastar_dependency") is True and requirement.get("test_dependency") is True:
            errors.append(f'{requirement}: "seastar_dependency" and "test_dependency" cannot both be true')
        settings = requirement.get("settings", {})
        if not isinstance(settings, dict) or not all(
                isinstance(key, str) and isinstance(value, str) for key, value in settings.items()):
            errors.append(f'{requirement}: "settings" must map setting names to quoted strings')
        conf = requirement.get("conf", {})
        if not isinstance(conf, dict) or not all(
                isinstance(key, str) and isinstance(value, (str, list)) for key, value in conf.items()):
            errors.append(f'{requirement}: "conf" must map configuration names to strings or lists')
    if errors:
        raise ValueError("\n".join(["conandata.yml is not well formed:", *errors]))


class ScyllaBuildDependencies(ConanFile):
    """Build-only C and C++ dependencies for Scylla."""

    settings = "os", "arch", "compiler", "build_type"

    def configure(self) -> None:
        """Set the options of the packages that the packages in conandata.yml depend on."""
        # Conan calls configure() before requirements().
        check_conandata(self.conan_data)
        for requirement in self.conan_data["requirements"]:
            for package, options in requirement.get("dependency_options", {}).items():
                for name, value in options.items():
                    setattr(self.options[f"{package}/*"], name, value)

    def requirements(self) -> None:
        """Require the packages that conandata.yml lists, with their options."""
        for requirement in self.conan_data["requirements"]:
            self.requires(f"{requirement['name']}/{requirement['version']}", options=requirement.get("options"))

    def generate(self) -> None:
        """Generate metadata for Scylla's selected build system."""
        # conandata.yml marks a header-only package by its missing "library".
        # Conan knows what the package really is.
        for requirement in self.conan_data["requirements"]:
            package_type = str(self.dependencies[requirement["name"]].package_type)
            if (package_type == "header-library") != ("library" not in requirement):
                raise ConanInvalidConfiguration(
                    f'conandata.yml: {requirement["name"]} is a {package_type}: '
                    'a package has no "library" if, and only if, it is header-only')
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
