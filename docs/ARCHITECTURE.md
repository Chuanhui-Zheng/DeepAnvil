# DeepAnvil Architecture

This document describes how DeepAnvil's harness is put together: the runtime process model,
context construction, durable state, tool-call pipeline, execution broker, OS sandbox, and
the surfaces (TUI, headless, servers) that sit on top.

## Repository map

| Path | Responsibility |
| --- | --- |
| `src/` | Thin CLI binary (`deepanvil`): argument parsing, console handling, dispatch to TUI, `exec`, servers, daemon, maintenance commands. |
| `crates/deepanvil-core` | Shared types: config, approval policy, tool types and schemas, conversation model, events, provider types, home resolution. |
| `crates/deepanvil-provider` | Provider transport: DeepSeek native Chat Completions loop plus OpenCode Console and generic OpenAI-compatible Chat Completions, SSE streaming, retries, prompt-cache layout, context accounting and compaction, summary cache, pricing. |
| `crates/deepanvil-runtime` | Runtime host/actor, turn kernel, thread store, sessions, rewind, goals, memory, alarms, schedules, subagents, workflows, MCP lifecycle, hooks, execution broker, terminal service, protocol servers, and the read-only `blueprint` kernel report. |
| `crates/deepanvil-tui` | Terminal UI: ratatui renderer, app state machine, composer, mention menu, approval panels, console surfaces, the ember forge theme, the animated pixel forge welcome mark, golden-frame tests. |
| `crates/deepanvil-tools` | Built-in tool executors, registry, output truncation/spill, workspace read/write guards, shell/sandbox integration. |
| `crates/deepanvil-platform` | OS primitives: filesystem identity and containment, process launch, signals, platform-specific helpers. |
| `crates/deepanvil-approval` | Approval modes, permission rules, grant evaluation, deny precedence. |
| `crates/deepanvil-mcp` | MCP client and transports (stdio, streamable HTTP, legacy SSE), OAuth login, tool/resource/prompt registry. |
| `crates/deepanvil-rewind` | Content-addressed checkpoint store, restore plans, journals, diffs. |
| `crates/deepanvil-file-search` | Incremental fuzzy file discovery and mention indexing. |
| `crates/deepanvil-computer-use` | macOS accessibility/screen driver for desktop control. |
| `crates/deepanvil-windows-sandbox*` | Windows AppContainer sandbox, helper setup, and runner. |

All workspace crates use the `deepanvil-*` prefix, matching the user-facing binary,
configuration, and paths.

## Process and ownership model

```
CLI (deepanvil)
 ├─ TUI (deepanvil-tui) ── surface client ──┐
 ├─ exec (headless, JSONL/text) ───────┤──> Runtime Host / Runtime Actor (deepanvil-runtime)
 ├─ app-server / acp / daemon ─────────┘        │
 │                                              ├─ Provider stream (deepanvil-provider) ── DeepSeek / Console / OpenAI-compatible API
 │                                              ├─ Tool scheduler ──> Tool executors (deepanvil-tools)
 │                                              ├─ Execution broker ──> Sandbox backend (OS)
 │                                              ├─ Thread store / session index (SQLite + JSONL)
 │                                              └─ Subagents / workflows / MCP / hooks / goals / memory
 └─ doctor, blueprint, rewind, storage, trust, mcp, workflow (local maintenance)
```

The runtime host owns turn lifecycle, cancellation, persistence, and terminal results. Every
surface (TUI, headless `exec`, ACP, app-server, daemon-attached sessions) drives the same host;
the TUI is a view/controller, not an agent loop. Background subagent workers are detached and
never hold the terminal open; they end when their task is gone or their lease is lost.

## Forge identity and Blueprint

DeepAnvil's product shell is deliberately distinct from the inherited harness. The default
`dark` and `light` TUI themes use an ember-on-graphite palette (`#FF8C42` accent, warm
steel text, forge-brown selection); the welcome screen draws an animated pixel forge
whose top face is struck by embers for twelve frames before settling into a still mark.
Colour is decorative: the mark, first-run flow, and all actions remain available on
monochrome and 16-colour terminals. `DEEPANVIL_COLOR=truecolor|256|16|none` overrides
terminal capability detection for deterministic recordings, CI snapshots, and
wrappers that hide `TERM`/`COLORTERM`; unknown values fall back to detection.

`deepanvil blueprint [--json]` is a new read-only kernel inspection surface in
`crates/deepanvil-runtime/src/blueprint.rs`. For one workspace it collects the effective
trust state, approval mode, execution profile, routed DeepSeek model, reasoning effort,
reply reserve, soft/hard/target compaction watermarks, prompt/summary cache contract,
the alphabetical tool catalog with action kind and read-only flags, and the OS sandbox
enforcement decision with probe evidence. It is offline and mutation-free: it never
starts MCP, contacts the provider, provisions capabilities, or writes config, trust, or
session state. JSON output uses `schemaVersion: 1` and camelCase fields so CI and editor
integrations can consume it as a stable contract. `doctor` answers "is this machine
healthy?"; `blueprint` answers "what contract will the kernel apply to this workspace?"

## Context construction

- **Transport.** DeepSeek Chat Completions with SSE streaming by default; `opencode-console`, `opencode-console-go`, and `openai-compatible` reuse the same SSE parser with standard Chat Completions payloads (Console adds `x-opencode-session`, and generic providers omit DeepSeek-only fields). DeepSeek keeps message roles
  aligned with DeepSeek's reasoning semantics: assistant `reasoning_content` returned on a tool
  turn is replayed in full on subsequent requests.
- **Models.** `deepseek-flash` (DeepSeek-V4.1-Flash) is the default for unset/`auto`; 
  `deepseek-v4-pro` is selectable via `/model`, `--model`, or `config.toml`. Both advertise a
  1M-token context window and up to 384K output tokens. `reasoning_effort` is explicit
  (`low`, `high`, `max`; default `max`).
- **Prefix-cache-friendly wire prompt.** The request prefix is append-only at the byte level:
  system prompt, tool catalog, and the stable history/summary baseline keep their exact serialized
  form across turns, tool loops, compaction, and resume. `reasoning_effort` and the tool catalog are
  part of the stable prefix so the cache key does not churn.
- **Compaction.** Soft compaction starts at 80% of the model's context window (the hard
  `compaction_threshold` defaults to 0.90), targeting at most ~48K tokens and capped at 60% of the
  soft window. The system prompt, tool catalog, and recent turns survive; older turns collapse into
  a summary baseline. Summary inputs are hashed and cached so identical prefixes never trigger a
  duplicate remote summary call. Retry authority is fingerprinted from effective settings and the
  tool catalog, so a mode/rule/profile change invalidates stale continuation decisions.
- **Images.** JPEG/PNG/GIF/WebP inputs are attached as atomic `[Image #N]` items. Flash consumes
  images directly; Pro uses Flash for task-aware visual analysis before continuing with Pro.
- **Pricing.** Cost estimates use DeepSeek's peak/off-peak schedule (Mon–Fri 01:00–04:00 and
  06:00–10:00 UTC, with Chinese public holidays off-peak) and cached prices refreshed from
  models.dev when stale.

## Durable state

Home directory resolution: `DEEPANVIL_HOME` overrides; otherwise `~/.deepanvil`. The directory is
created on first launch and never shares state with any other product.

| Location | Content |
| --- | --- |
| `<home>/config.toml` | User configuration: provider, model, base URL, reasoning effort, mode, approval rules, sandbox/network policy, MCP servers, hooks, external tools, budgets, pricing overrides. |
| `<home>/auth.json` | API key, written with `0600` permissions by the setup flow or `--api-key`. |
| `<home>/sessions/` | Local JSONL conversation transcripts; human-readable and resumable. |
| `<home>/sessions-index.sqlite3` | Session index: ids, titles, project, timestamps, archived state, and metadata for fast search. |
| `<home>/goals.sqlite3` | Persistent goals, turns, budgets, and audit state. |
| `<home>/memory/index.sqlite3` | Memory index over durable project facts and preferences. |
| `<home>/task-output/archive.sqlite3` | Persisted terminal/task output chunks and offsets. |
| `<home>/checkpoints/` | Content-addressed file pre-images for rewind. |
| `<home>/attachments/` | Materialized large Goal pastes with validated paths and transactional cleanup. |

Project state lives in `.deepanvil/` (`config.toml`, skills, agents, workflows). A project becomes
trusted only through the first-run Welcome dialog or `/trust add`; project configuration is
stripped of execution authority (mode, permission rules, MCP servers, hooks, external tools,
subagent/workflow definitions, budgets) before merge. User configuration is authoritative.

**Thread store.** Conversations are projected into a SQLite-backed thread store with paged reads,
message scanning, asset/spill handling, retention, and revision-checked writes. Goal/session
storage runs outside the async actor loop so slow disk or a busy database never freezes cancel
or status controls.

**Rewind.** Before each `edit` / `write_file`, the pre-image is stored in content-addressed
checkpoints (the most recent 100 stay file-restorable). Restores are journaled and can be rolled
back; edits made by shell commands or external processes are reported as untracked and never
restored.

## Tool-call pipeline

1. **Spec.** Each tool registers a typed `ToolSpec`: name, JSON schema, description, and
   capability requirements. The registry is shared by built-ins, MCP tools
   (`mcp__<server>__<tool>`), external tools, and workflow tools.
2. **Request.** The model emits a tool call. The runtime validates it against the schema and
   resolves approval: CLI/config mode, permission rules, per-folder trust, session grants, and
   sandbox policy are intersected. Conflicting rules resolve to the most restrictive decision
   (`deny` > `prompt` > `allow`). `plan` is a hard read-only ceiling no rule can widen.
3. **Schedule.** Read-only tools may run concurrently; side-effecting tools serialize through
   the tool scheduler. Long-running `bash` commands are detached from the tool call into
   task-owned terminal/process sessions controlled by `task_id`.
4. **Execute.** The tool executor runs inside the capability ceiling. File tools enforce
   workspace identity and containment, refuse links escaping the workspace, and edit through
   descriptor-backed opens. Shell launches go through the execution broker (below). MCP and
   external tools use their configured transport with the same approval gating.
5. **Result.** Output is bounded with truncation/spill: large results stay in the session log and
   the model pages through them with `read_file` or searches them with `grep`. Results are
   projected back to the model and to surface events (`tool_requested`, `tool_completed`, ...).

The default catalog includes file tools (`read_file`, `write_file`, `edit`, `apply_patch`, `glob`,
`grep`, `list_files`, `read_document`, `git_status`), shell/task tools (`bash`, `task_read_output`,
`task_send_input`, `task_wait`, `task_stop`, `task_list`), web tools (`web_search`, `web_fetch`,
`deepseek_web`), agent tools (`subagent`, `subagent_message`, `workflow`, `run_script`), planning
and goal tools (`update_plan`, `create_goal`, `get_goal`, `update_goal`), memory tools
(`memory_read`, `memory_write`, `history_search`), interaction tools (`ask_user_question`,
`report_blocker`, `alarm`, `schedule`), skills, MCP, external tools, and macOS `computer`.

**Continuation and execution scopes.** Synchronous, async, nested, workflow, hosted, and recovered
child agents share one durable execution scope per root task tree. The default 32 execution
leases are a capacity ceiling; overflow queues without spawning workers, and parents waiting on
children yield their lease. Continuation state is a digest-verified conversation checkpoint, never
a Rust future or process stack. A tool admitted with unknown external side effects makes the
continuation `indeterminate` until a later safe checkpoint covers its result.

## Execution broker and sandbox

Security-sensitive launches follow `CapabilityRequest → EffectiveCapability::resolve → ExecutionBroker → backend`.

- **Capability resolution.** `CapabilityRequest` is immutable input. Resolution intersects the
  request, the parent `CapabilityCeiling`, and the approval-mode ceiling: boolean capabilities,
  filesystem roots, denied roots, and network targets. Relative paths and `ParentDir` components
  are rejected before backend canonicalization. Child agents must pass `ensure_subset_of`; the
  broker's final check also covers roots and targets, so a forged or stale materialized capability
  cannot widen the parent.
- **Workspace identity.** `WorkspaceIdentity` canonicalizes the workspace root and cwd, checks
  containment, and detects root replacement on Unix with a device/inode fingerprint before and
  after cwd resolution.
- **Backends.**
  - **macOS:** Seatbelt (`sandbox-exec`) workspace-write profiles scoped to the workspace; no
    global read. A restrictive probe detects containers/privileged runtimes that cannot enforce
    profile policy.
  - **Linux:** requires a fully enforced Landlock + seccomp ruleset for workspace-write and
    read-only profiles; bubblewrap is preferred where available. Landlock roots are opened as
    descriptor-backed `PathBeneath` rules and failures are fatal rather than dropped.
  - **Windows:** AppContainer + ConPTY native adapters obtain broker authorization before
    handle-based spawning; protocol command arrays launch as native argv without shell re-parsing.
- **Receipts and denial evidence.** Every broker launch returns a `CapabilityReceipt` (request id,
  process class, final booleans, cwd, roots, network targets, backend, enforcement state). JSONL
  permission events carry the command, cwd, and capability context. Only a backend/kernel can emit
  a `SandboxDenialReceipt`; stderr text is diagnostic and cannot authorize a retry. Retry grants are
  fingerprinted and invalidated by settings/catalog changes.
- **No silent fallback.** If OS enforcement is required and unavailable, DeepAnvil advertises the
  degradation once at startup, removes new-process shell tools from the model catalog, and rejects
  stale shell calls. It never runs a plain host shell as a compatibility fallback. `full-auto`
  selects a user-trusted Full Access path only when no stricter profile is active; that path is
  surfaced as an advisory receipt and is not described as sandboxed.
- **Network.** Sandboxed runs have no network unless the resolved capability includes specific
  network targets; the runtime provides a loopback proxy for allowed network access. Network and
  writes outside trusted roots require approval.

## Surfaces

- **TUI.** Ratatui + crossterm renderer, responsive layout, ember forge dark/light themes
  with an animated pixel forge welcome mark, golden-frame tests. Surfaces include the
  composer, `@` mention and `/` command menus, approval panel, sessions/threads console,
  config, MCP, goals, workflows, agents, schedule, and help. First run walks through folder
  trust and the DeepSeek API key (`~/.deepanvil/auth.json`).
- **Blueprint.** `deepanvil blueprint [--json]` renders the effective DeepSeek contract for a
  workspace without network access or state mutation.
- **Headless `deepanvil exec`.** Same runtime host with a versioned JSONL event stream, verifier gate
  (exit 2 on verifier failure), typed budget stops (exit 4), signal exits (128 + signal), and
  resumable sessions via `deepanvil exec resume`.
- **ACP / app-server.** `deepanvil acp` serves Agent Client Protocol over stdio; `deepanvil app-server`
  serves the JSON-RPC app protocol with streaming request ids. Both expose thread, turn, shell,
  permission, file-search, and mention-search methods.
- **Daemon.** `deepanvil daemon` serves shared ACP sessions on a restricted local Unix socket;
  `deepanvil attach` and `deepanvil acp-bridge` connect clients.

## Reliability

- TUI, headless, ACP, and JSONL sessions share one host for turn ownership, cancellation,
  persistence, and terminal results.
- SIGINT/SIGTERM/SIGHUP stop a run like an ordinary exit; duplicate stop requests count once and
  exit code is 128 + signal.
- Cancelling a foreground turn stops the subagent tree it owns; unrelated detached work stays.
- Session switches start the replacement before closing the current runtime; rename, fork,
  archive, and delete are revision-checked and durable; stale events from previous attachments
  are ignored.
- Durable prompt queues and child continuations project the same queued, resumable,
  indeterminate, and terminal states across TUI, ACP, JSONL, and headless surfaces.

## Related documents

- [Capability Kernel](architecture/capability-kernel.md)
- [Harness contract](harness-contract.md)
- [Goal mode](goal-mode.md)
- [Memory](memory.md)
- [Subagents](subagents.md)
- [ACP daemon](acp-daemon.md)
- [Rewind file checkpoints](design/rewind-file-checkpoints.md)
