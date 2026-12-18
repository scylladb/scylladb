#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Assemble release notes from per-change fragments.

Every user-visible change adds one Markdown file (a "fragment") to a section
directory under docs/release-notes/, for example
docs/release-notes/40-bug-fixes/12345-lwt-timeout.md. Nothing lists the
fragments by name, so concurrent changes and backports never conflict.

A section directory is named NN-slug: NN orders the sections, and its
_section.md file starts with "# <Section title>". The rest of _section.md
tells contributors what belongs in the section and is not rendered.

This module is both the Sphinx extension that renders the fragments into the
release notes page, and the library behind scripts/release-notes.py, which
assembles the notes at release time. It must not import Sphinx at module
level, so the script runs without the documentation toolchain.
"""

import re
from dataclasses import dataclass, field
from pathlib import Path

SECTION_DIRECTORY_PATTERN = re.compile(r"^\d{2}-[a-z0-9]+(?:-[a-z0-9]+)*$")
SECTION_DESCRIPTION_FILE = "_section.md"
FRAGMENT_SUFFIX = ".md"
# Archived release notes: docs/release-notes/X.Y.Z.md. Release candidates are not
# archived; their notes are rendered from the entries without consuming them.
ARCHIVE_PATTERN = re.compile(r"^(\d+\.\d+\.\d+)\.md$")
NON_ARCHIVE_PAGES = {"index.md", "README.md"}
# Replaced, in pages under docs/release-notes/, by the assembled notes.
PAGE_MARKER = "<!-- scylladb-release-notes -->"


class ReleaseNotesError(Exception):
    pass


@dataclass
class Section:
    directory: Path
    title: str
    fragments: list[Path] = field(default_factory=list)


def _section_title(directory: Path, problems: list[str]) -> str:
    description = directory / SECTION_DESCRIPTION_FILE
    if not description.is_file():
        problems.append(f"{directory}: missing {SECTION_DESCRIPTION_FILE}")
        return directory.name.split("-", 1)[1].replace("-", " ").capitalize()
    first_line = description.read_text().partition("\n")[0]
    if not first_line.startswith("# "):
        problems.append(f"{description}: first line must be '# <Section title>'")
        return directory.name
    return first_line[2:].strip()


def _check_fragment(path: Path, problems: list[str]) -> bool:
    """Append the fragment's problems to problems; return whether it is valid."""
    if path.suffix != FRAGMENT_SUFFIX:
        problems.append(f"{path}: release notes fragments are Markdown and end in {FRAGMENT_SUFFIX}")
        return False
    text = path.read_text().strip()
    if not text:
        problems.append(f"{path}: empty fragment")
        return False
    valid = True
    if re.match(r"[-*+]\s", text):
        problems.append(f"{path}: write the text of the entry without a leading list marker; it is added when rendering")
        valid = False
    in_code_block = False
    for line in text.splitlines():
        if line.lstrip().startswith("```"):
            in_code_block = not in_code_block
        elif not in_code_block and re.match(r"#{1,6}\s", line):
            problems.append(f"{path}: headings are not allowed in a fragment; the section provides the heading")
            valid = False
            break
    return valid


def collect_sections(release_notes_directory: Path | str) -> tuple[list[Section], list[str]]:
    """Return the sections in order, with their valid fragments sorted by file name,
    and the problems found. Invalid fragments and directories are left out.
    """
    release_notes_directory = Path(release_notes_directory)
    problems = []
    sections = []
    for entry in sorted(release_notes_directory.iterdir()):
        if entry.is_dir():
            if not SECTION_DIRECTORY_PATTERN.match(entry.name):
                problems.append(f"{entry}: section directories are named NN-lowercase-slug, with two digits")
                continue
            section = Section(entry, _section_title(entry, problems))
            for fragment in sorted(entry.iterdir()):
                if fragment.name == SECTION_DESCRIPTION_FILE:
                    continue
                if fragment.is_dir():
                    problems.append(f"{fragment}: section directories do not nest")
                    continue
                if _check_fragment(fragment, problems):
                    section.fragments.append(fragment)
            sections.append(section)
        elif entry.name not in NON_ARCHIVE_PAGES and not ARCHIVE_PATTERN.match(entry.name):
            problems.append(f"{entry}: fragments go in a section directory, not directly in {release_notes_directory}")
    return sections, problems


def fragment_count(sections: list[Section]) -> int:
    return sum(len(section.fragments) for section in sections)


def _render_fragment(path: Path) -> str:
    lines = path.read_text().strip().splitlines()
    rendered = ["- " + lines[0]]
    rendered += ["  " + line if line.strip() else "" for line in lines[1:]]
    return "\n".join(rendered)


def render_sections(sections: list[Section], heading_level: int = 2) -> str:
    """Render non-empty sections as Markdown; return "" if there are no fragments."""
    parts = []
    for section in sections:
        if not section.fragments:
            continue
        parts.append(f"{'#' * heading_level} {section.title}")
        parts.append("\n".join(_render_fragment(fragment) for fragment in section.fragments))
    return "\n\n".join(parts) + "\n" if parts else ""


def archived_versions(release_notes_directory: Path | str) -> list[str]:
    """Return the archived release notes' versions, newest first."""
    versions = []
    for entry in Path(release_notes_directory).iterdir():
        match = ARCHIVE_PATTERN.match(entry.name)
        if entry.is_file() and match:
            numbers = tuple(int(n) for n in match.group(1).split("."))
            versions.append((numbers, entry.name[:-len(".md")]))
    return [name for _, name in sorted(versions, reverse=True)]


def render_page_content(release_notes_directory: Path | str) -> tuple[str, list[str]]:
    """Return the Markdown that replaces PAGE_MARKER in the release notes page,
    and the problems found in the fragments, which it leaves out."""
    sections, problems = collect_sections(release_notes_directory)
    parts = ["## Unreleased changes", ""]
    unreleased = render_sections(sections, heading_level=3)
    parts.append(unreleased or "No changes have been recorded since the last release.\n")
    versions = archived_versions(release_notes_directory)
    if versions:
        parts += ["## Previous releases", "", "```{toctree}", ":maxdepth: 1", ""]
        parts += versions
        parts += ["```", ""]
    return "\n".join(parts), problems


# -- Sphinx extension

DOCS_SUBDIRECTORY = "release-notes"


def _inject_release_notes(app, docname, source):
    if not docname.startswith(DOCS_SUBDIRECTORY + "/") or PAGE_MARKER not in source[0]:
        return
    from sphinx.util import logging
    content, problems = render_page_content(Path(app.srcdir) / DOCS_SUBDIRECTORY)
    # Warn rather than fail: the docs CI build turns warnings into errors,
    # while one bad entry should not break publishing the whole site.
    for problem in problems:
        logging.getLogger(__name__).warning(problem, location=docname)
    source[0] = source[0].replace(PAGE_MARKER, content)


def _always_reread_release_notes(app, env, added, changed, removed):
    # Adding or removing a fragment changes no tracked file, so reread the
    # (small) release notes pages on every build.
    return [docname for docname in env.found_docs if docname.startswith(DOCS_SUBDIRECTORY + "/")]


def setup(app):
    app.connect("source-read", _inject_release_notes)
    app.connect("env-get-outdated", _always_reread_release_notes)
    return {
        "version": "0.1",
        "parallel_read_safe": True,
        "parallel_write_safe": True,
    }
