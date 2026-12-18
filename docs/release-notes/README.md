# Release notes entries

Every change that users or operators can notice records a release notes entry
in the same commit: a short Markdown file in one of the section directories
here. The documentation build and `scripts/release-notes.py` assemble the
entries into the release notes, so nothing lists them by name: concurrent
changes do not conflict, and a backport carries its entry to the release
branch with it.

## When to add an entry

Add an entry for anything a user or operator can observe: new features, changed
behavior or defaults, user-visible bug fixes, performance improvements, new or
removed configuration options, metrics, REST endpoints and nodetool commands,
and deprecations.

Skip it for changes nobody outside the development team can observe: refactoring,
tests, CI and build changes, developer documentation, and fixes to bugs that
were never released.

## Writing an entry

1. Pick the section directory, for example `40-bug-fixes/`. Each directory's
   `_section.md` says what belongs in it.
2. Name the file after the change, as `<issue>-<short-slug>.md` when there is
   an issue (`12345-lwt-timeout-on-node-restart.md`) or `<short-slug>.md` when
   there is not. The name only has to be unique; entries are listed in file
   name order.
3. Write the entry for users, not developers: what changed and how it affects
   them, in one to three sentences. Reference the issue. Write the text only:
   no leading `-` and no headings; the build makes each file one list item.

```markdown
Lightweight transactions no longer time out while a node in the cluster is
restarting ([#12345](https://github.com/scylladb/scylladb/issues/12345)).
```

A change that belongs in two sections, such as a new feature that also changes
a default, adds a file to each.

Check the entries with `scripts/release-notes.py check`. The documentation build
renders them under "Unreleased changes" in `index.md`. It warns about the same
problems and leaves the bad entries out; the documentation CI build fails on
the warnings.

## Release process

- **Cutting a release branch.** The branch carries every entry on master at the
  branch point. On master, remove those entries so the next release does not
  repeat them, and commit:

  ```
  scripts/release-notes-prune.sh $(git merge-base master branch-X.Y)
  ```

- **Releasing X.Y.Z** (on the release branch), for the first release of the
  branch and for each point release such as 2027.1.2 alike. Move the unreleased
  entries into `X.Y.Z.md`, which the release notes page lists under "Previous
  releases", and commit:

  ```
  scripts/release-notes.py release X.Y.Z
  git add docs/release-notes
  git commit
  ```

  Each point release thus lists the changes backported since the previous one.

  `scripts/release-notes.py render` prints the same Markdown without changing
  anything, for a GitHub release, an announcement, or a release candidate.
  Release candidates are not archived.

An entry merged to master after the branch point and backported to the branch
appears in both the branch's next point release and master's next release.

## Sections

A section is a directory named `NN-slug`; the two digits `NN` order the
sections. Its `_section.md` starts with `# <Section title>`, followed by
guidance for contributors that is not rendered. To add a section, add a
directory with a `_section.md`.
