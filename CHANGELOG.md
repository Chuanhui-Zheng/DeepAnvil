# Changelog

All notable changes to DeepAnvil Agent are documented in this file. The project follows
a rolling release cadence, with 21 tagged releases between September 12 and
December 29, 2026.

## [v1.0.1](docs/releases/v1.0.1.md) — 2026-12-29

Consolidated release after v1.0.0: Forge identity, Blueprint, multi-provider management,
provider-fetched model lists, and multiple install methods.

- Forge identity: ember-on-graphite truecolor themes, animated pixel forge welcome mark,
  and the DeepAnvil workbench header
- `deepanvil blueprint [-C DIR] [--json]`: read-only contract report covering workspace,
  model, context, tools, and sandbox
- Providers: DeepSeek, OpenCode Console (pay-as-you-go and Go), and any OpenAI-compatible
  endpoint; shared API key + URL setup, 1M context defaults, system proxy support, and
  `auto` provider kind detection from the API URL
- `/provider` manager: add and remove connections, fetch model lists with `Ctrl+R`, filter
  with Search models, toggle models or whole providers with `Space`, with connections in
  `~/.deepanvil/providers.toml` and keys in `~/.deepanvil/auth.json`; only model IDs
  containing `deepseek` (case-insensitive) are shown and saved
- `/model` lists enabled models from every enabled provider as `provider/model`; choosing
  one switches provider, URL, and API key and strips the prefix on the wire; no prices;
  non-DeepSeek models are hidden
- Install methods: npm wrapper, curl installer, and PowerShell installer on the website
- Health: `deepanvil doctor --online`, provider and TUI tests, site, docs, and Chinese
  desktop guide updated

## [v1.0.0](docs/releases/v1.0.0.md) — 2026-12-28

DeepAnvil 1.0: public homepage, first-run demo animation, architecture documentation, and a
release-readiness pass across the workspace.

- English product homepage with install commands, feature tour, FAQ, and changelog at
  <https://chuanhui-zheng.github.io/DeepAnvil/>
- `docs/demo.gif` demonstrates the first-run flow: trust the workspace, paste a DeepSeek
  API key (masked input), confirm save, and enter the TUI
- New architecture documentation and repository cleanup
- Version aligned to 1.0.0 across CLI, package metadata, and docs

## [v0.7.1](docs/releases/v0.7.1.md) — 2026-12-17

Reliability, security fixes, and Windows parity.

- Hardened file writes against symlink escapes and descriptor reuse
- Deterministic signal handling and exit codes across TUI, exec, and daemon
- Windows AppContainer/ConPTY and path-case fixes
- Background task completion notifications are bounded and race-free

## [v0.7.0](docs/releases/v0.7.0.md) — 2026-12-10

Image input, pricing, and provider resilience.

- Clipboard and path image attachments with atomic `[Image #N]` items and previews
- Cost estimates follow DeepSeek peak/off-peak pricing with optional price refresh
- Retry, backoff, and streaming resilience improvements for long sessions

## [v0.6.2](docs/releases/v0.6.2.md) — 2026-12-04

Prefix-cache tuning and context compaction.

- Append-only wire prompt ordering keeps system, tools, history, and summaries stable
- Automatic compaction past the 80% threshold preserves system prompt and recent turns
- Hashed summary cache eliminates duplicate remote summary calls
- Reasoning-effort controls and prefix-cache diagnostics

## [v0.6.1](docs/releases/v0.6.1.md) — 2026-11-28

Runtime contract hardening and diagnostics.

- Expanded runtime and platform contract suites across Unix and Windows
- `deepanvil doctor` reports sandbox backend, trust, auth, and endpoint readiness
- Capability and approval receipts included in JSONL permission events

## [v0.6.0](docs/releases/v0.6.0.md) — 2026-11-23

TUI polish, sessions console, and theming.

- Console with thread search, sessions, goals, workflows, MCP, and config surfaces
- Improved composer, queued input, diff view, and dark/light themes
- `--resume`, `--fork`, rename, archive, restore, and copy session ID flows

## [v0.5.3](docs/releases/v0.5.3.md) — 2026-11-18

Computer use, file search, and mention search.

- macOS computer-use driver with explicit app grants and window confirmation
- Streaming fuzzy file search across multiple roots
- Unified mention search for files, skills, plugins, and MCP resources

## [v0.5.2](docs/releases/v0.5.2.md) — 2026-11-13

ACP, app-server, daemon, and attach.

- Agent Client Protocol and JSON-RPC app-server surfaces over stdio
- Shared ACP sessions on a restricted local socket with `daemon`, `attach`, and `acp-bridge`
- Stable JSONL contract for headless runs

## [v0.5.1](docs/releases/v0.5.1.md) — 2026-11-08

Subagents, workflows, and scheduling.

- Synchronous, async, and resumable child agents with durable execution scopes
- QuickJS JavaScript workflows with child agents and durable run state
- Alarms and recurring tasks surfaced in `/schedule`, `/tasks`, and `/agents`

## [v0.5.0](docs/releases/v0.5.0.md) — 2026-11-03

Rewind checkpoints, durable memory, and goals.

- Pre-image checkpoints for every edit and write; `/rewind` and `deepanvil rewind`
- `memory_write` / `memory_read` and `/memory` with bounded project facts
- Persistent `/goal` objective with audit-gated completion and optional token budget

## [v0.4.2](docs/releases/v0.4.2.md) — 2026-10-29

MCP client, hooks, skills, and project instructions.

- stdio, streamable HTTP, and SSE MCP servers with OAuth and bearer tokens
- Lifecycle hooks and external tools declared in user configuration
- Markdown skills, `AGENTS.md` discovery, and `.deepanvil/config.toml`

## [v0.4.1](docs/releases/v0.4.1.md) — 2026-10-24

Capability kernel and OS sandbox backends.

- Capability request/resolution/intersection and broker-enforced process launches
- macOS Seatbelt, Linux Landlock + seccomp (bubblewrap preferred), Windows AppContainer
- Denial receipts, degradation handling, and no silent host fallback

## [v0.4.0](docs/releases/v0.4.0.md) — 2026-10-19

Managed shell, background tasks, and exec JSONL.

- `bash` as the single command entry point with persistent task sessions
- `task_read_output`, `task_send_input`, `task_wait`, `task_stop`
- `deepanvil exec --output-format jsonl` event stream, exit codes, and verifier loop
- `plan` mode and `ask_user_question` structured prompts

## [v0.3.2](docs/releases/v0.3.2.md) — 2026-10-14

Interactive surfaces: mention menu, approvals, and console.

- Approval panels with once / exact / session / persistent rule choices
- `@` mention menu, `/` command menu, and `?` help surface
- Console surfaces for model, reasoning effort, mode, MCP, and sessions

## [v0.3.1](docs/releases/v0.3.1.md) — 2026-10-09

Terminal UI shell, composer, and status bar.

- ratatui/crossterm renderer with responsive layout and themes
- Streaming message area, collapsible reasoning, and tool output rail
- Multi-line composer, input history, and status bar with mode, model, and context

## [v0.3.0](docs/releases/v0.3.0.md) — 2026-10-04

Runtime actor, sessions, and durable thread store.

- Runtime host owns turns, cancellation, persistence, and terminal results
- SQLite thread store plus JSONL conversation transcripts
- Session resume, fork, and history projection across surfaces

## [v0.2.1](docs/releases/v0.2.1.md) — 2026-09-29

Spec-driven tool registry and workspace file tools.

- Tool registry with typed specs, validation, and capability declarations
- `read_file`, `write_file`, `edit`, `glob`, `grep`, `list_files`, workspace read guards
- Output truncation, spilling, and structured tool results

## [v0.2.0](docs/releases/v0.2.0.md) — 2026-09-24

DeepSeek provider with streaming and reasoning replay.

- DeepSeek Chat Completions client with SSE streaming and retries
- Explicit reasoning effort (`low`, `high`, `max`) and `reasoning_content` replay
- Model catalog normalization for `deepseek-flash` and `deepseek-v4-pro`

## [v0.1.1](docs/releases/v0.1.1.md) — 2026-09-19

Core types, approvals, and folder trust.

- Shared core types for messages, tools, approvals, providers, and config
- Approval modes and strict permission-rule evaluation
- Folder trust storage and untrusted read-only baseline

## [v0.1.0](docs/releases/v0.1.0.md) — 2026-09-14

Foundation: workspace, CLI, and configuration.

- Cargo workspace, root CLI binary, and command structure
- Configuration loading with user/project precedence and environment overrides
- Initial `deepanvil doctor` scaffolding and home directory layout
