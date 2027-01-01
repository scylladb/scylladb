#!/usr/bin/env python3
# Copyright 2026-present ScyllaDB
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

"""Update conan-binaries.lock from conan.lock and ScyllaDB's Conan remotes.

Run it after every change of conan.lock, or of options, settings or conf in
conandata.yml, and review the difference. For each architecture, it pins a
binary for every package that has none, or whose recipe revision, options,
settings or conf changed. Compiler settings do not count, as binaries of other
compilers are compatible. Other pins are kept, unless they do not go together
with a new one: the package ID of a library depends on those of its
dependencies.

To replace the binary of a package that did not change, delete its lines from
conan-binaries.lock first.

The local Conan cache is ignored, so only uploaded binaries can be pinned. The
result does not depend on the compiler of this machine either. The Conan home
must have been set up by configure.py.
"""

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

from conan_package_arguments import CONAN_CPPSTD_ARGUMENT, conan_package_arguments

REPO_ROOT = Path(__file__).resolve().parent.parent
BINARIES_LOCKFILE = REPO_ROOT / 'conan-binaries.lock'
ARCHITECTURES = ('x86_64', 'armv8')
REMOTES = ('scylladb-conan', 'scylladb-conan-proxy')

# Conan prefers the binaries of the compiler nearest to the one in the profile.
# Name one, so that the choice does not depend on this machine. It need not
# follow the toolchain: dev/conan/compatibility.py lets other compilers use the
# binaries, so a new compiler requires neither new binaries nor new pins.
PROFILE = '''\
[settings]
arch={architecture}
build_type=Release
compiler=clang
compiler.cppstd=gnu20
compiler.libcxx=libstdc++11
compiler.version=22
os=Linux
'''


def without_timestamp(reference: str) -> str:
    return reference.partition('%')[0]


def resolve_graph(architecture: str) -> dict:
    """Return the nodes of the dependency graph, with the binaries that the remotes have for them."""
    requirements = yaml.safe_load((REPO_ROOT / 'conandata.yml').read_text())['requirements']
    with tempfile.TemporaryDirectory() as temporary_directory:
        profile = Path(temporary_directory) / 'profile'
        profile.write_text(PROFILE.format(architecture=architecture))
        output = subprocess.check_output(
            ['conan', 'graph', 'info', 'conanfile.py',
             f'--profile:all={profile}',
             CONAN_CPPSTD_ARGUMENT,
             *conan_package_arguments(requirements),
             '--lockfile=conan.lock',
             *(f'--remote={remote}' for remote in REMOTES),
             f'--core-conf=core.cache:storage_path={Path(temporary_directory) / "empty-cache"}',
             '--format=json'],
            cwd=REPO_ROOT, text=True)
    return {node_id: node for node_id, node in json.loads(output)['graph']['nodes'].items()
            if node['recipe'] != 'Consumer' and node['context'] == 'host'}


def build_configuration(info: dict) -> dict:
    """Return what a binary must have in common with the graph to be usable, from Conan's description of either.

    This leaves out the compiler settings: dev/conan/compatibility.py decides about them.
    """
    return {
        # "conan graph info" reports options that are not set, as None. "conan list" leaves them out.
        'options': {name: value for name, value in info.get('options', {}).items() if value is not None},
        'settings': {name: value for name, value in info.get('settings', {}).items() if name.partition('.')[0] != 'compiler'},
        # "conan list" reports the values as strings, "conan graph info" as they are.
        'conf': {name: str(value) for name, value in info.get('conf', {}).items()},
    }


def binary_build_configuration(pin: str) -> dict:
    """Return the build_configuration() of a pinned binary, according to the remotes."""
    # Conan reports it only when not asked for a package revision.
    recipe, _, package = pin.partition(':')
    package_id = package.partition('#')[0]
    output = subprocess.check_output(
        ['conan', 'list', f'{recipe}:{package_id}', *(f'--remote={remote}' for remote in REMOTES), '--format=json'],
        cwd=REPO_ROOT, text=True)
    name, _, recipe_revision = recipe.partition('#')
    results = json.loads(output)
    for result in results.values():
        if 'error' not in result:
            return build_configuration(result[name]['revisions'][recipe_revision]['packages'][package_id]['info'])
    errors = '\n'.join(f"  {remote}: {result['error']}" for remote, result in results.items())
    sys.exit(f'Cannot get the build configuration of {pin}:\n{errors}\n'
             f'If it is no longer on the remotes, delete it from {BINARIES_LOCKFILE.name} to pin another binary.')


def pins_with_current_build_configuration(nodes: dict, old_pins: list[str]) -> list[str]:
    """Return the old pins of packages in the graph, without those whose build_configuration() differs from the graph's."""
    current = {without_timestamp(node['ref']): build_configuration(node['info']) for node in nodes.values()}
    return [pin for pin in old_pins
            if (recipe := pin.partition(':')[0]) in current and binary_build_configuration(pin) == current[recipe]]


def update_pins(nodes: dict, old_pins: list[str]) -> tuple[list[str], list[str]]:
    """Return the pinned binaries for the graph, and the packages that the remotes have no binary for."""
    old_pin_of_recipe = {pin.partition(':')[0]: pin for pin in old_pins}
    resolved_pins = {}
    dependencies = {}
    for node in nodes.values():
        recipe = without_timestamp(node['ref'])
        resolved_pins[recipe] = f"{recipe}:{node['package_id']}#{node['prev']}" if node['prev'] else None
        # These include the indirect dependencies.
        dependencies[recipe] = {without_timestamp(nodes[node_id]['ref']) for node_id in node['dependencies'] if node_id in nodes}

    # The package ID of a package may depend on those of its dependencies, so
    # the pins of both must come from the same graph: either the one that we
    # just resolved, or the one that the old pins came from. Replacing a pin can
    # thus require replacing others, both of dependencies and of dependents.
    replaced = {recipe for recipe in resolved_pins if recipe not in old_pin_of_recipe}
    while True:
        more = set()
        for recipe in resolved_pins:
            if recipe in replaced:
                more |= {dependency for dependency in dependencies[recipe]
                         if resolved_pins[dependency] != old_pin_of_recipe.get(dependency)}
            elif dependencies[recipe] & replaced:
                more.add(recipe)
        if more <= replaced:
            break
        replaced |= more

    pins = {recipe: resolved_pins[recipe] if recipe in replaced else old_pin_of_recipe[recipe] for recipe in resolved_pins}
    return sorted(pin for pin in pins.values() if pin), sorted(recipe for recipe, pin in pins.items() if not pin)


def main() -> int:
    argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args()

    old_pins = json.loads(BINARIES_LOCKFILE.read_text())
    new_pins = {}
    complete = True
    for architecture in ARCHITECTURES:
        nodes = resolve_graph(architecture)
        kept_pins = pins_with_current_build_configuration(nodes, old_pins.get(architecture, []))
        new_pins[architecture], missing = update_pins(nodes, kept_pins)
        for recipe in missing:
            print(f'{architecture}: no compatible binary on the remotes for {recipe}', file=sys.stderr)
            complete = False
    BINARIES_LOCKFILE.write_text(json.dumps(new_pins, indent=4) + '\n')
    return 0 if complete else 1


if __name__ == '__main__':
    sys.exit(main())
