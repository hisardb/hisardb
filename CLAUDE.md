# Shared repository instructions
@AGENTS.md

Use the same project knowledge and engineering policies as Codex. `.claude/skills` is a symlink to `.agents/skills`; do not copy skills into it. If native skill discovery differs, read the relevant `.agents/skills/<name>/SKILL.md` directly. Do not duplicate policy text here.

In Claude Code, the built-in explorer in AGENTS.md maps to the `Explore` subagent and the built-in worker to the `general-purpose` subagent.
