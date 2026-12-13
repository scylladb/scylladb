#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#

#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""
Discover Scylla's own C++20 module interface and implementation units.

A module interface unit is a *.cppm file outside the bundled and
third-party directories; its module (or partition) name comes from its
`export module` declaration. configure.py imports this file to set up the
build, and build.ninja runs it on every build (--output) to list the
modules into a file that is rewritten only when the list changes, so that
adding, removing or renaming a module reruns configure.py, but editing one
does not. CMakeLists.txt applies the same rules.

A module implementation unit is a *.cc file whose module declaration is
`module name;`. It is listed too, because whatever imports the module may
need it linked, whether or not the binary lists the source.
"""

import argparse
import os
import re

# Directories that never contain Scylla's own module interface units: build
# output, bundled third-party code (git submodules, and the wrappers in
# modules/, which the build systems set up explicitly), version control and
# agent worktrees.
excluded_dirs = {'build', 'modules', '.git', '.claude', 'seastar', 'abseil', 'fmt', 'swagger-ui', 'tools/cqlsh', 'tools/python3'}

module_declaration_re = re.compile(r'^\s*export\s+module\s+([\w.:]+)\s*;', re.MULTILINE)
implementation_declaration_re = re.compile(r'^module\s+([\w.]+)\s*;', re.MULTILINE)


def _walk(repodir, suffix):
    """Yield the repository-relative paths of the files named *suffix, outside excluded_dirs."""
    for dirpath, dirs, files in os.walk(repodir):
        reldir = os.path.relpath(dirpath, repodir)
        dirs[:] = [d for d in dirs if os.path.normpath(os.path.join(reldir, d)) not in excluded_dirs]
        for name in files:
            if name.endswith(suffix):
                yield os.path.normpath(os.path.join(reldir, name))


def find_local_modules(repodir):
    """Return a sorted list of (module name, source path) pairs."""
    modules = []
    for path in _walk(repodir, '.cppm'):
        with open(os.path.join(repodir, path)) as f:
            match = module_declaration_re.search(f.read())
        if not match:
            raise Exception(f'{path}: no `export module` declaration found')
        modules.append((match.group(1), path))
    names = [name for name, _ in modules]
    duplicates = sorted(set(name for name in names if names.count(name) > 1))
    if duplicates:
        raise Exception(f'C++20 modules declared by more than one *.cppm file: {", ".join(duplicates)}')
    return sorted(modules)


def find_module_implementation_units(repodir):
    """Return a sorted list of (module name, source path) pairs of the *.cc module implementation units."""
    units = []
    for path in _walk(repodir, '.cc'):
        with open(os.path.join(repodir, path), errors='replace') as f:
            # The module declaration follows the license header and the
            # global module fragment, which holds only a few #includes.
            match = implementation_declaration_re.search(f.read(4096))
        if match:
            units.append((match.group(1), path))
    return sorted(units)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--repo', default='.', help='repository root')
    parser.add_argument('--output', required=True, help='file to write the list to, if it changed')
    args = parser.parse_args()
    contents = ''.join(f'{name} {path}\n' for name, path in find_local_modules(args.repo))
    contents += ''.join(f'{name} {path} implementation\n' for name, path in find_module_implementation_units(args.repo))
    try:
        with open(args.output) as f:
            if f.read() == contents:
                return
    except FileNotFoundError:
        pass
    os.makedirs(os.path.dirname(args.output) or '.', exist_ok=True)
    with open(args.output, 'w') as f:
        f.write(contents)


if __name__ == '__main__':
    main()
