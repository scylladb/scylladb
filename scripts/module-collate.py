#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#

#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""
Turn a translation unit's P1689 dependency scan into the inputs that ninja
and the compiler need to build it against the C++20 modules it imports.

configure.py writes a map from each module's name to its BMI and to the
modules that it imports itself. For one translation unit, this script reads
the scan, follows the imports (directly and through the modules it imports)
and writes:

- a ninja dyndep file that makes the unit's compile depend on the BMIs of
  those modules;
- a response file with a -fmodule-file=<name>=<BMI> flag for each of them,
  which the compile command passes as @file.

Output files are rewritten only when their contents change, so that the
compile command reruns only when the set of imported modules does.
"""

import argparse
import json
import os
import sys


def requires_of(scan_path):
    with open(scan_path) as f:
        scan = json.load(f)
    return [req['logical-name'] for rule in scan.get('rules', []) for req in rule.get('requires', [])]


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
    parser.add_argument('--map', required=True, help='JSON map from module name to {"pcm": ..., "imports": [...]}')
    parser.add_argument('--object', required=True, help='the ninja output that the dyndep file describes')
    parser.add_argument('--dyndep', required=True, help='dyndep file to write')
    parser.add_argument('--modmap', required=True, help='compiler response file to write')
    parser.add_argument('scan', help='P1689 scan of the translation unit')
    args = parser.parse_args()

    with open(args.map) as f:
        modules = json.load(f)

    needed = set()
    pending = requires_of(args.scan)
    while pending:
        name = pending.pop()
        if name in needed:
            continue
        if name not in modules:
            sys.exit(f"{args.object}: imports module '{name}', which configure.py doesn't know how to build")
        needed.add(name)
        pending.extend(modules[name]['imports'])

    pcms = ' '.join(modules[name]['pcm'] for name in sorted(needed))
    write_if_changed(args.dyndep, f'ninja_dyndep_version = 1\nbuild {args.object}: dyndep | {pcms}\n')
    write_if_changed(args.modmap, ''.join(f'-fmodule-file={name}={modules[name]["pcm"]}\n' for name in sorted(needed)))


if __name__ == '__main__':
    main()
