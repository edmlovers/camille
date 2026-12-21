## Coding conventions

- **Self-documenting code only**: Express intent through clear names, types, and structure. Write zero comments (`//` or `/* */`) in source code; only Go tool directives (`//go:embed`, `//go:build`, `//go:generate`) are allowed when functionally required.

## Agent skills

### Issue tracker

Issues and specs are tracked in GitHub Issues (`edmlovers/camille`) via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five canonical triage labels (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout (`GLOSSARY.md` and `docs/adr/` at the repo root). See `docs/agents/domain.md`.
