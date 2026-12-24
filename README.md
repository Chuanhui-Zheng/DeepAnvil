<p align="center">
  <img src="https://chuanhui-zheng.github.io/DeepAnvil/assets/deepanvil-mark.svg" alt="DeepAnvil" width="112" height="112">
</p>

<h1 align="center">DeepAnvil Agent</h1>

<p align="center"><strong>A DeepSeek-native coding agent harness for your terminal.</strong></p>

<p align="center">
  <a href="https://github.com/Chuanhui-Zheng/DeepAnvil/releases/latest"><img alt="Latest release" src="https://img.shields.io/github/v/release/Chuanhui-Zheng/DeepAnvil"></a>
  <a href="LICENSE"><img alt="MIT license" src="https://img.shields.io/github/license/Chuanhui-Zheng/DeepAnvil"></a>
  <a href="https://www.rust-lang.org/"><img alt="Rust" src="https://img.shields.io/badge/rust-2024%20edition-orange"></a>
  <a href="https://chuanhui-zheng.github.io/DeepAnvil/"><img alt="Homepage" src="https://img.shields.io/badge/homepage-deepanvil-ff8c42"></a>
</p>

DeepAnvil is a local terminal coding agent built around DeepSeek. Hand it a task and it
reads code, edits files, runs commands, streams reasoning, verifies the result, and
keeps working until the task is done or it needs you. Use the interactive TUI for
hands-on work or `deepanvil exec` for scripts and CI. DeepAnvil is written in Rust, runs
entirely on your machine, and is MIT licensed.

[Website](https://chuanhui-zheng.github.io/DeepAnvil/) · [Changelog](CHANGELOG.md) · [Releases](https://github.com/Chuanhui-Zheng/DeepAnvil/releases) · [Architecture](docs/ARCHITECTURE.md)

![DeepAnvil Agent's first run: trust the workspace, then enter a DeepSeek API key](docs/demo.gif)

*First run in a new workspace: review the security boundary, trust the folder, then
paste your DeepSeek API key. The key is saved to `~/.deepanvil/auth.json`.*

## Install

DeepAnvil ships as a single Rust binary. Build and install the current release from source
with Cargo (Rust 1.88 or newer):

```sh
git clone https://github.com/Chuanhui-Zheng/DeepAnvil.git
cd DeepAnvil
cargo install --path . --locked
```

Or use the installer, which clones the latest main branch, builds it, and drops
`deepanvil` in `~/.local/bin`:

```sh
curl -fsSL https://chuanhui-zheng.github.io/DeepAnvil/install.sh | sh
```

Verify the install:

```sh
deepanvil --version
deepanvil doctor
```

DeepAnvil targets macOS, Linux, and Windows on arm64 and x64. Platform-specific
sandbox backends enable OS-enforced shell isolation: Seatbelt on macOS
(`sandbox-exec`), Landlock + seccomp on Linux (with bubblewrap preferred where
available), and AppContainer on Windows.

## First run and the API key

Start DeepAnvil from a project directory:

```sh
cd ~/src/app
deepanvil
```

The first launch in a folder walks through two screens:

1. **Welcome / folder trust.** Review the workspace path, the auth file location
   (`~/.deepanvil/auth.json`), and the local doctor results. Select **Trust workspace**
   to load project configuration, instructions, skills, agents, and workflows from
   `.deepanvil/`. Trust never weakens the OS sandbox. Choose **Continue untrusted** to
   run read-only with no network.
2. **Step 1: API Key.** Create a key at
   <https://platform.deepseek.com/api_keys>, paste it into the field (input is
   masked), and press `Enter`. The key is written with `0600` permissions and
   confirmed with **API key saved successfully!** Press `Enter` to enter the TUI.

Prefer environment variables or the CLI for automation?

```sh
export DEEPSEEK_API_KEY=sk-...
deepanvil --api-key "$DEEPSEEK_API_KEY"          # not recommended for shared shells
deepanvil --model deepseek-v4-pro
deepanvil --api-key sk-... --base-url https://api.deepseek.com
```

`DEEPANVIL_API_KEY`, `DEEPANVIL_MODEL`, `DEEPANVIL_BASE_URL`, `DEEPANVIL_MODE`,
`DEEPANVIL_REASONING_EFFORT`, and `DEEPANVIL_HOME` override the config file. The legacy
`DEEPANVIL_*` environment names are still read as fallbacks. Use `/model` inside
the TUI to switch between `deepseek-flash` (DeepSeek-V4.1-Flash, the default) and
`deepseek-v4-pro`; both use a 1M-token context window.

> **Never paste a secret you do not own into a demo or recording.** The GIF above
> uses a throwaway account and a revoked key.

## Use

```sh
deepanvil                                         # interactive TUI (Full Access by default)
deepanvil --plan                                  # read-only plan mode
deepanvil --mode auto-edit                        # sandboxed writes, shell needs approval
deepanvil --resume [SESSION_ID]                   # resume a saved conversation
deepanvil --fork SESSION_ID                       # branch a saved conversation
deepanvil exec "fix the failing test"             # headless run, text output
deepanvil exec --verifier "cargo test" "fix it"   # gate the run on a real command
deepanvil exec --output-format jsonl "audit auth" # structured event stream
printf '%s' "$PROMPT" | deepanvil exec -          # keep prompt text out of argv
deepanvil exec resume --last "continue"           # continue the latest headless session
deepanvil rewind --at MID --dry-run               # preview file + conversation rollback
deepanvil doctor --online                         # check key, trust, sandbox, endpoint
deepanvil mcp add <name> -- <command> [args...]   # register a stdio MCP server
deepanvil acp                                     # Agent Client Protocol over stdio
deepanvil app-server                              # JSON-RPC app protocol over stdio
deepanvil daemon / attach / acp-bridge            # shared sessions over a local socket
deepanvil workflow list                           # inspect local workflows
```

### The terminal UI

Run `deepanvil` in a project. The first run asks you to trust the folder, then to save
your DeepSeek API key. After that:

- **Mention and command.** `@` mentions files, skills, plugins, and MCP resources;
  `$` inserts a skill; `/` opens the command menu; `?` lists every key. `Ctrl+V`
  attaches a clipboard image on terminals that support bracketed paste.
- **Follow along.** Replies are marked `●`, reasoning collapses to a single
  `⋯ thinking` line, and tool output sits under a `│` rail. `Ctrl+O` expands the
  latest collapsed output; `Ctrl+Shift+O` expands all of it.
- **Steer a running turn.** `Esc` closes an open menu first and interrupts the turn
  only when no menu is open. `Enter` queues a follow-up; `Ctrl+Enter` steers the
  running turn on terminals with the kitty keyboard protocol; `Ctrl+B` moves it to
  the background.
- **Approve tool calls.** Risky calls open an approval panel: allow once, allow this
  exact call, allow the tool for the session, or deny. `Shift+Tab` cycles
  `suggest → auto-edit → full-auto → plan`.
- **Background work.** `/tasks` shows background turns, subagents, commands,
  monitors, and workflow children. `/agents` opens live subagent conversations;
  `/workflows` shows the workflow run tree.
- **MCP servers.** Servers connect in the background as soon as the TUI opens.
  `/mcp` reports status and lets you reconnect, log in, or log out; each MCP prompt
  is exposed as `/mcp__<server>__<prompt>`.
- **Plan, goals, and recap.** `/plan` investigates read-only and ends with a plan to
  approve. `/goal` sets a persistent objective that survives restarts. `/recap`
  summarizes the session, and `/side` opens a side conversation.
- **Sessions.** `/new`, `/resume`, `/fork`, `/rename`, `/archive`, `/delete`, and
  `/copy` manage local conversations. `Ctrl+T` opens the console.
- **Rewind.** `/rewind` restores files and conversation to the state before any
  earlier user turn. Pre-images of every `edit` and `write_file` are stored in
  content-addressed checkpoints.
- **Memory.** `memory_write` stores durable preferences, corrections, and project
  facts; `/memory` lists, opens, and deletes entries; `/remember` saves one manually.

The full key map is in the [Terminal UI guide](https://chuanhui-zheng.github.io/DeepAnvil/docs/#terminal-ui)
and [docs/architecture](docs/ARCHITECTURE.md).

## What it does

- **DeepSeek-native loop.** Uses Chat Completions with SSE streaming, replays
  `reasoning_content` across tool turns, and keeps the prompt prefix append-only so
  DeepSeek prefix-cache hit rates stay high through multi-turn loops, compaction, and
  resume. Default reasoning effort is `max`; choose `low`, `high`, or `max`.
- **1M-token context.** Automatic compaction past the 80% threshold preserves the
  system prompt, the tool catalog, and recent turns. Compaction summaries are hashed
  so identical prefixes never trigger duplicate remote summary calls.
- **Spec-driven tools.** Every built-in, MCP, and external tool declares a spec and
  capability requirements. Reads run directly; writes, shell, network, and agent
  actions follow approval mode, permission rules, and sandbox policy. Highlights:
  `read_file`, `write_file`, `edit`, `apply_patch`, `glob`, `grep`, `list_files`,
  `bash`, `task_*` process controls, `web_search`, `web_fetch`, `deepseek_web`,
  `read_document`, `git_status`, `subagent`, `workflow`, `ask_user_question`,
  `update_plan`, goal tools (`create_goal`, `get_goal`, `update_goal`), memory tools,
  `alarm`, `schedule`, and `report_blocker`.
- **Managed shell.** `bash` is the only command entry point. Commands belong to the
  task, not the tool call: long builds, CI watches, and interactive PTY sessions keep
  running after the call returns. `yield_time_ms` bounds only the wait, while
  `timeout_ms` is the real deadline. `task_read_output`, `task_send_input`,
  `task_wait`, and `task_stop` control them by `task_id`.
- **Approval-aware automation.** Modes: `suggest`, `auto-edit`, `full-auto`, and
  `plan`. Tool specs and permission rules intersect to a capability set; when rules
  conflict, the most restrictive decision wins. Grants can be scoped to one call, an
  exact command, a tool for the session, or saved as persistent config rules.
- **Sandboxed execution.** Shell processes are launched through an execution broker
  (`CapabilityKernel` → backend). macOS uses Seatbelt profiles scoped to the
  workspace; Linux requires a fully enforced Landlock + seccomp ruleset (bubblewrap
  when available); Windows uses AppContainer + ConPTY. If OS enforcement is
  unavailable, DeepAnvil advertises the degradation once, removes shell tools from the
  catalog, and never silently falls back to a plain host shell.
- **Durable runtime.** A single runtime host owns turns, cancellation, persistence,
  and terminal results across TUI, headless, ACP, and JSONL. Sessions are local JSONL
  transcripts plus a SQLite index; goals, memory, schedules, and tasks are durable.
  `--resume` continues a conversation; `--fork` branches one; `deepanvil exec resume`
  continues headless.
- **Persistent goals.** `/goal` sets an objective that auto-continues after
  successful turns, survives restarts, and only marks complete or blocked after a
  goal audit. A cumulative token budget can stop automatic continuation.
- **Subagents and workflows.** Synchronous and async subagents, plus QuickJS-based
  JavaScript workflows, share one durable execution scope per root task tree. Child
  agents get a runtime-owned continuation id and can be resumed with `resume_from`.
- **MCP and skills.** Local stdio, streamable HTTP, and legacy SSE MCP servers with
  OAuth or bearer auth. Markdown skills are injected with `$skill`; project
  `.deepanvil/` config, instructions, skills, plugins, and workflows load only after the
  folder is trusted.
- **Rewind and checkpoints.** `/rewind` (or `deepanvil rewind`) restores files and/or
  conversation state to any earlier turn, with journaled, rollback-safe restores.
- **Structured contracts.** `deepanvil exec --output-format jsonl`, `deepanvil app-server`,
  and `deepanvil acp` expose stable event streams for editors, harnesses, and CI.
  Documented in [docs/harness-contract.md](docs/harness-contract.md).

## Approval modes

| Mode | Reads | Edits | Shell | Network |
| --- | --- | --- | --- | --- |
| `plan` | yes | no (hard ceiling) | no | no |
| `suggest` | yes | ask | ask | ask |
| `auto-edit` | yes | yes (inside workspace policy) | ask / sandboxed | ask / sandboxed |
| `full-auto` | yes | yes | yes, within policy (Full Access is explicit) | policy |

Explicit user permission rules can pre-approve specific tools or targets. A `deny`
rule always wins. `plan` is a hard read-only ceiling that no permission rule, project
file, or interactive answer can widen. Permissions are enforced again at the
execution broker, so a stale or forged capability cannot escalate a child process.

## Development

```sh
cargo check --workspace        # fast type-check of all crates
cargo test --workspace         # runtime, tool, TUI, and contract tests
cargo run -- --help            # run the CLI from the workspace
cargo run --exec -- "reply with ok"
```

Workspace layout:

| Crate | Role |
| --- | --- |
| `deepanvil-agent` (root `src/`) | CLI entry point, command dispatch, console handling |
| `deepanvil-core` | Shared config, approval, tool, provider, and protocol types |
| `deepanvil-runtime` | Runtime actor, turn engine, sessions, threads, goals, memory, workflows, servers |
| `deepanvil-tui` | Terminal UI: renderer, composer, surfaces, golden frame tests |
| `deepanvil-tools` | Built-in tools, workspace file access, shell, sandbox bridge |
| `deepanvil-provider` | DeepSeek provider: SSE transport, retries, compaction, pricing |
| `deepanvil-platform` | OS abstractions, process launch, filesystem primitives |
| `deepanvil-approval` | Permission rules, modes, and grant evaluation |
| `deepanvil-mcp` | MCP client, transports, registry, OAuth |
| `deepanvil-rewind` | Content-addressed file checkpoints and restore journals |
| `deepanvil-file-search` | Incremental fuzzy file search and mention indexing |
| `deepanvil-computer-use` | macOS accessibility and screen control driver |
| `deepanvil-windows-sandbox*` | Windows AppContainer sandbox and setup helpers |

The internal crate names keep the historical `deepanvil-*` prefix; user-facing
configuration and binaries use `deepanvil`. Project state lives in `.deepanvil/`, and the
default home is `~/.deepanvil`.

## Configuration

User configuration is `<home>/config.toml` (normally `~/.deepanvil/config.toml`).
Trusted projects may add `.deepanvil/config.toml`, `AGENTS.md`, `.deepanvil/skills/`,
`.deepanvil/agents/`, and `.deepanvil/workflows/`. Project files are stripped of execution
authority (mode, permission rules, MCP servers, hooks, external tools, budgets) before
merge; those settings come only from user-owned configuration.

```toml
model = "deepseek-v4-pro"          # or "deepseek-flash" (default)
reasoning_effort = "max"           # low | high | max
mode = "auto-edit"                 # suggest | auto-edit | full-auto | plan

[approval]
rules = [
  { tool = "bash", pattern = "cargo test *", decision = "allow" },
  { tool = "write_file", pattern = "secrets/**", decision = "deny" },
]

[sandbox]
network = "off"                    # workspace-write runs cannot reach the network

[mcp.servers.docs]
command = "npx"
args = ["-y", "@modelcontextprotocol/server-filesystem", "."]
```

See [docs/architecture/capability-kernel.md](docs/architecture/capability-kernel.md)
for the capability model and [docs/harness-contract.md](docs/harness-contract.md)
for every event and exit code.

## Releases

DeepAnvil follows a rolling release history; every component landed with its own tagged
release. See [CHANGELOG.md](CHANGELOG.md) for the full list (20 releases from
`v0.1.0` through `v1.0.0`) and [GitHub Releases](https://github.com/Chuanhui-Zheng/DeepAnvil/releases)
for notes and source archives.

## License and acknowledgements

MIT. See [LICENSE](LICENSE). DeepAnvil builds on the architecture of the MIT-licensed
independent product by Chuanhui Zheng; see [NOTICE](NOTICE) for
attribution details and [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for how the
harness is put together.
