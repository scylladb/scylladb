# ScyllaDB — AI Agent Instructions

This file routes you to the relevant instruction files.
Do NOT load all files at once — read only what applies to your current task.

## Instruction Files

- `.github/copilot-instructions.md` — build system, test runner, code philosophy, test philosophy, Git/GitHub workflow, external communication
- `.github/instructions/cpp.instructions.md` — C++ style, Seastar patterns, memory, error handling (for `*.cc`, `*.hh`)
- `.github/instructions/python.instructions.md` — Python style, testing conventions (for `*.py`)
- `.github/instructions/review.instructions.md` — code review process and checks
- `skills/unflake-test/SKILL.md` — fix flaky tests: diagnosis, 20 fix strategies with commit examples, verification

## Which files to read

- **Always read** `.github/copilot-instructions.md` for build/test commands and project values
- **If editing C++ files** (`*.cc`, `*.hh`): also read `.github/instructions/cpp.instructions.md`
- **If editing Python files** (`*.py`): also read `.github/instructions/python.instructions.md`
- **Before starting a code review**: read `.github/instructions/review.instructions.md`
- **If diagnosing or fixing a flaky test**: also read `skills/unflake-test/SKILL.md`

Claude Code loads `.github/instructions/` automatically through the `.claude/rules`
symlink, scoped by each file's `paths:` frontmatter; Copilot and CodeRabbit read it
natively. Keep shared agent guidance there rather than in agent-specific skills.

A new file in `.github/instructions/` needs both an `applyTo:` key (for Copilot) and a
matching `paths:` key (for Claude Code) in its frontmatter, as in `cpp.instructions.md`.
A file without `paths:` is loaded into every Claude Code session; leave it out only when
that is intended, as it is for `review.instructions.md`.
