#!/usr/bin/env python3
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Check, render and release the release notes entries in docs/release-notes/.

See docs/release-notes/README.md for the workflow. Pruning master after
cutting a release branch is done by scripts/release-notes-prune.sh.
"""

import argparse
import sys
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parent.parent
RELEASE_NOTES_DIRECTORY = REPOSITORY / "docs" / "release-notes"
sys.dont_write_bytecode = True  # keep docs/_ext clean
sys.path.insert(0, str(REPOSITORY / "docs" / "_ext"))

from scylladb_release_notes import (  # noqa: E402
    ARCHIVE_PATTERN,
    ReleaseNotesError,
    collect_sections,
    fragment_count,
    render_sections,
)


def fragments_of(sections) -> list[Path]:
    return [fragment for section in sections for fragment in section.fragments]


def collect_valid_sections():
    sections, problems = collect_sections(RELEASE_NOTES_DIRECTORY)
    if problems:
        raise ReleaseNotesError("\n".join(problems))
    return sections


def command_check(arguments: argparse.Namespace) -> None:
    sections = collect_valid_sections()
    print(f"{fragment_count(sections)} release notes entries, no problems found")


def command_render(arguments: argparse.Namespace) -> None:
    sections = collect_valid_sections()
    sys.stdout.write(render_sections(sections, heading_level=arguments.heading_level))


def command_release(arguments: argparse.Namespace) -> None:
    if not ARCHIVE_PATTERN.match(f"{arguments.version}.md"):
        raise ReleaseNotesError(f"{arguments.version}: not a release version such as 2027.1.2 (release candidates are not archived; use render)")
    archive = RELEASE_NOTES_DIRECTORY / f"{arguments.version}.md"
    if archive.exists():
        raise ReleaseNotesError(f"{archive} already exists")
    sections = collect_valid_sections()
    body = render_sections(sections) or "No changes were recorded for this release.\n"
    fragments = fragments_of(sections)
    archive.write_text(f"# ScyllaDB {arguments.version}\n\n{body}")
    for fragment in fragments:
        fragment.unlink()
    print(f"Wrote {archive.relative_to(REPOSITORY)} and removed {len(fragments)} entries.")
    print("Review, then: git add docs/release-notes && git commit")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    subcommands = parser.add_subparsers(required=True)

    check = subcommands.add_parser("check", help="validate the entries and section directories")
    check.set_defaults(command=command_check)

    render = subcommands.add_parser("render", help="print the unreleased notes as Markdown, e.g. for a GitHub release")
    render.add_argument("--heading-level", type=int, default=2, help="Markdown heading level of the sections")
    render.set_defaults(command=command_render)

    release = subcommands.add_parser(
        "release",
        help="on a release branch: write docs/release-notes/VERSION.md from the entries and delete the entries")
    release.add_argument("version", help="the version being released, e.g. 2027.1.0 or 2027.1.2")
    release.set_defaults(command=command_release)

    arguments = parser.parse_args()
    try:
        arguments.command(arguments)
    except ReleaseNotesError as error:
        sys.exit(str(error))


if __name__ == "__main__":
    main()
