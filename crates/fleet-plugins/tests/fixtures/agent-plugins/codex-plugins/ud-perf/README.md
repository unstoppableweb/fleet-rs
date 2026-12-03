# Generated Codex Plugin

This directory is generated from the canonical source plugin under `plugins/`.
Do not edit files in this tree by hand; update source content and rerun `npm run plugins:generate` instead.
Hooks and standalone custom agents are not formally supported by Codex plugin manifests as of March 30, 2026. This bundle includes compatibility projections for those source assets instead of claiming native install support.

## Contract

- Per-plugin Codex manifests live at `.codex-plugin/plugin.json`.
- Codex plugins can bundle `skills/`, `.mcp.json`, `.app.json`, and `assets/` at the plugin root.
- Repository-local Codex marketplaces live at `.agents/plugins/marketplace.json`.
- Marketplace plugin entries use `source: { source: "local", path: "./codex-plugins/<plugin>" }` plus `policy.installation`, `policy.authentication`, and `category`.
- Skills are directories with `SKILL.md`; optional skill metadata goes in `agents/openai.yaml`.
- `agents/openai.yaml` currently supports appearance metadata, `policy.allow_implicit_invocation`, and dependency declarations.
- Explicit invocation uses `$<plugin-name>:<skill-name>` (e.g., `$ud-git:open-pr`). Setting `policy.allow_implicit_invocation: false` disables automatic invocation while preserving explicit `$skill` usage.
- Current Codex docs describe hooks as Codex configuration behavior, not as a native plugin-packaged contract. This repo therefore bundles hooks as a compatibility artifact with an explicit note instead of claiming native plugin install support.
- Current Codex docs describe custom subagents as `.codex/agents/*.toml` configuration, not as plugin-distributed assets. Source `agents/*.md` are therefore projected into explicit Codex skills during generation.
- https://developers.openai.com/codex/plugins/build
- https://developers.openai.com/codex/skills
- https://developers.openai.com/codex/mcp
- https://developers.openai.com/codex/subagents

## Projected Skills

- `react-memory-patterns` from skill `react-memory-patterns`
- `memory-audit` from command `memory-audit`
- `memory-auditor` from agent `memory-auditor`

## Compatibility Notes

- Source agent `memory-auditor` is emitted as explicit skill `memory-auditor` because current Codex plugin packaging supports skills, not packaged custom subagents.
- Standalone custom agents are not formally supported by Codex plugin manifests as of March 30, 2026. Source agents are emitted as explicit-invocation skills with `agents/openai.yaml` metadata.
