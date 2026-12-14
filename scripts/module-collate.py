#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#

#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""
Turn a translation unit's P1689 dependency scan into the inputs that ninja
and the compiler need to build it against Scylla's own C++20 modules.

configure.py discovers Scylla's module interface units (*.cppm) and writes a
map from each module name to its BMI and to the P1689 scan of its interface.
For one translation unit, this script reads the scan of that unit, follows the
local modules it imports (directly and through the modules it imports) and
writes:

- a ninja dyndep file that makes the unit's compile depend on the BMIs of
  the modules whose declarations it can see: those it imports, and those
  that they re-export (`export import`), recursively. A partition that
  another partition of the same module imports counts as re-exported,
  even without `export`: a unit that imports a partition of its own module
  also imports what that partition imports ([module.import]/7);
- a response file with a -fmodule-file=<name>=<BMI> flag for every module
  it imports directly or indirectly, which the compile command passes as
  @file (the compiler needs the BMIs of modules imported indirectly, too).

A BMI that the unit reaches only through a module that imports it without
re-exporting it is read, but is not a dependency. Clang's reduced BMIs make
changes non-cascading: when such a module changes, the BMI of the module
that imports it is rebuilt, but comes out unchanged unless the change shows
through its interface, and the unit then need not be rebuilt (see
"Experimental Non-Cascading Changes" in clang's StandardCPlusPlusModules
documentation). --all-dependencies makes every BMI a dependency instead.

Modules not in the map (std, seastar, boost, ...) are left to the global
module flags. Output files are rewritten only when their contents change, so
that the compile command reruns only when the set of imported modules does.
"""

import argparse
import json
import os
import re


def requires_of(ddi_path):
    with open(ddi_path) as f:
        scan = json.load(f)
    names = []
    for rule in scan.get('rules', []):
        for req in rule.get('requires', []):
            names.append(req['logical-name'])
    return names


def provider_of(ddi_path):
    """The module a scan provides, and the source file that provides it."""
    with open(ddi_path) as f:
        scan = json.load(f)
    for rule in scan.get('rules', []):
        for prov in rule.get('provides', []):
            return prov['logical-name'], prov.get('source-path')
    return None, None


_export_import_re = re.compile(r'^\s*export\s+import\s+([\w.]*(?::[\w.]+)?)\s*;', re.M)
_partition_import_re = re.compile(r'^\s*(?:export\s+)?import\s+(:[\w.]+)\s*;', re.M)


def reexports_of(ddi_path):
    """The modules whose declarations an importer of a module interface sees through it.

    Those are the modules it re-exports with `export import`, and the
    partitions of its own module that it imports.
    """
    name, source = provider_of(ddi_path)
    if not source:
        return []
    with open(source) as f:
        text = f.read()
    primary = name.split(':')[0]
    deps = set(_export_import_re.findall(text)) | set(_partition_import_re.findall(text))
    return sorted(primary + dep if dep.startswith(':') else dep for dep in deps)


def write_if_changed(path, contents):
    try:
        with open(path) as f:
            if f.read() == contents:
                return
    except FileNotFoundError:
        pass
    tmp = path + '.tmp'
    with open(tmp, 'w') as f:
        f.write(contents)
    os.replace(tmp, path)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--map', required=True, help='JSON map from module name to {"pcm": ..., "ddi": ...}')
    parser.add_argument('--object', required=True, help='the ninja output that the dyndep file describes')
    parser.add_argument('--dyndep', required=True, help='dyndep file to write')
    parser.add_argument('--modmap', required=True, help='compiler response file to write')
    parser.add_argument('--all-dependencies', action='store_true',
                        help='make every imported BMI a dependency, not only those whose declarations are visible')
    parser.add_argument('ddi', help='P1689 scan of the translation unit')
    args = parser.parse_args()

    with open(args.map) as f:
        local_modules = json.load(f)

    needed = []
    seen = set()
    pending = [name for name in requires_of(args.ddi) if name in local_modules]
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        needed.append(name)
        pending.extend(dep for dep in requires_of(local_modules[name]['ddi']) if dep in local_modules)
    needed.sort()

    if args.all_dependencies:
        visible = needed
    else:
        visible = []
        seen = set()
        pending = [name for name in requires_of(args.ddi) if name in local_modules]
        while pending:
            name = pending.pop()
            if name in seen:
                continue
            seen.add(name)
            visible.append(name)
            pending.extend(dep for dep in reexports_of(local_modules[name]['ddi']) if dep in local_modules)
        visible.sort()

    pcms = ' '.join(local_modules[name]['pcm'] for name in visible)
    write_if_changed(args.dyndep, f'ninja_dyndep_version = 1\nbuild {args.object}: dyndep | {pcms}\n')
    write_if_changed(args.modmap, ''.join(f'-fmodule-file={name}={local_modules[name]["pcm"]}\n' for name in needed))


if __name__ == '__main__':
    main()
