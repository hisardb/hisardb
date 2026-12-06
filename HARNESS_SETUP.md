# Harness setup

Copy this directory's contents (including hidden directories) into a clean HisarDB repository. Start a new Codex session at repository root. The project uses AGENTS.md and .agents/skills; no mandatory runtime override or fixed custom agent roster is imposed. Use built-in subagents if available, with focused briefs from AGENTS.md. The three-concurrent-agent guideline is a policy, not an enforced configuration. Check your installed Codex version and permissions before adding runtime config.

For Claude Code, CLAUDE.md imports the shared instructions and `.claude/skills` is a symlink to `.agents/skills`, so both tools read one skill source; keep the symlink intact when copying the harness. `.claude/settings.json` carries the shared permission rules and disables auto memory; personal overrides belong in the ignored `.claude/settings.local.json`. No Claude-specific agents are required. Verify discovery with your installed client.

Suggested first prompt (Turkish):

> AGENTS.md kurallarına göre HisarDB M0 araştırmasını başlat. Partition key + sort key, ordered range partitioning ve hash partitioning alternatiflerini bağımsız araştır. Range scan consistency, pagination, recovery ve compute pushdown etkilerini karşılaştır. Kaynaklı bir araştırma notu ve proposed ADR hazırla. Henüz implementation başlatma; kritik kararları benimle değerlendir.

Sources for harness conventions (not database architecture evidence):
- https://developers.openai.com/blog/rethinking-skills-and-prompts-for-gpt-6-astra
- https://developers.openai.com/cookbook/examples/codex/iterating-development-workflows-with-codex
- https://developers.openai.com/api/reference/cli

This package has not been executed inside a live Codex or Claude session. Validate skill discovery and delegation in the installed client. Historical READMEs are deliberately not copied into the new repository: they contain implementation claims that are not verified for the greenfield project.
