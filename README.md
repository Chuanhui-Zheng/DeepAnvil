<p align="center">
  <img src="https://chuanhui-zheng.github.io/DeepAnvil/assets/deepanvil-mark.svg" alt="DeepAnvil" width="112" height="112">
</p>

<h1 align="center">DeepAnvil Agent</h1>

<p align="center"><strong>A DeepSeek-first coding agent harness for your terminal, with OpenCode Console and any OpenAI-compatible model.</strong></p>

<p align="center">
  <a href="https://github.com/Chuanhui-Zheng/DeepAnvil/releases/latest"><img alt="Latest release" src="https://img.shields.io/github/v/release/Chuanhui-Zheng/DeepAnvil"></a>
  <a href="LICENSE"><img alt="MIT license" src="https://img.shields.io/github/license/Chuanhui-Zheng/DeepAnvil"></a>
  <a href="https://www.rust-lang.org/"><img alt="Rust" src="https://img.shields.io/badge/rust-2024%20edition-orange"></a>
  <a href="https://chuanhui-zheng.github.io/DeepAnvil/"><img alt="Homepage" src="https://img.shields.io/badge/homepage-deepanvil-ff8c42"></a>
</p>

DeepAnvil is a local terminal coding agent built around DeepSeek. Hand it a task and it
reads code, edits files, runs commands, streams reasoning, verifies the result, and
keeps working until the task is done or it needs you. It also connects to OpenCode
Console (pay-as-you-go or Go) and any OpenAI Chat Completions compatible provider by API
key and base URL. Use the interactive TUI for hands-on work or `deepanvil exec` for
scripts and CI. DeepAnvil is written in Rust, runs entirely on your machine, and is MIT
licensed.

[Website](https://chuanhui-zheng.github.io/DeepAnvil/) · [Changelog](CHANGELOG.md) · [Releases](https://github.com/Chuanhui-Zheng/DeepAnvil/releases) · [Architecture](docs/ARCHITECTURE.md)

![DeepAnvil Agent's first run: trust the workspace, then enter an API key](docs/demo.gif)

*First run in a new workspace: review the security boundary and trust the folder. The
recording shows the earlier API-key step; current builds also ask for the API URL, let
you fetch and enable provider models with `Ctrl+R`, and then start coding. The key is
saved to `~/.deepanvil/auth.json`; the provider connection and enabled model list are saved
to `~/.deepanvil/providers.toml` (with legacy fields in `~/.deepanvil/config.toml`).*

## Install

DeepAnvil ships as a single Rust binary. Build and install the current release from source
with Cargo (Rust 1.88 or newer):

```sh
git clone https://github.com/Chuanhui-Zheng/DeepAnvil.git
cd DeepAnvil
cargo install --path . --locked
```

Or install with npm (builds the single binary through Cargo), the shell installer, or PowerShell:

```sh
# npm (Node.js + Cargo)
npm i -g github:Chuanhui-Zheng/DeepAnvil

# macOS / Linux
curl -fsSL https://chuanhui-zheng.github.io/DeepAnvil/install.sh | sh

# Windows PowerShell
irm https://chuanhui-zheng.github.io/DeepAnvil/install.ps1 | iex
```

The shell installer clones the latest `main` branch, builds it, and drops `deepanvil`
in `~/.local/bin`; PowerShell does the same under the user's local prefix.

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

The first launch in a folder walks through these screens:

1. **Welcome / folder trust.** Review the workspace path, the auth file location
   (`~/.deepanvil/auth.json`), and the local doctor results. Select **Trust workspace**
   to load project configuration, instructions, skills, agents, and workflows from
   `.deepanvil/`. Trust never weakens the OS sandbox. Choose **Continue untrusted** to
   run read-only with no network.
2. **Step 1: API Key & URL.** Paste the API key for your configured provider (masked).
   Use `Tab` to move to the **API URL** field; it is prefilled with the provider's
   default endpoint. Press `Ctrl+R` to fetch the model list from the provider using
   that key and URL, or `Enter` to save the credentials and continue.
3. **Step 2: Select Models.** Press `R` or `Ctrl+R` if you have not fetched yet. The
   fetched provider models are listed with checkboxes; use `↑`/`↓` to move, `Space` to
   toggle, `A` to toggle all, and `Enter` to save the enabled models. Only enabled
   models appear in the TUI model window (`/model` or `Ctrl+T`), prefixed as
   `provider/model`, with no prices shown. Add or remove providers and fetch their models
   later from `/provider`.
4. **Setup Complete.** DeepAnvil saves the key in `~/.deepanvil/auth.json` with `0600`
   permissions and saves the provider connection in `~/.deepanvil/providers.toml` (plus
   legacy `provider`, `base_url`, and `enabled_models` in `~/.deepanvil/config.toml`).
   Press `Enter` to enter the TUI.

The default provider is DeepSeek. Every provider uses the same **Step 1: API Key &
URL** screen, input boxes, and model-selection checklist. Default DeepSeek keys are
created at <https://platform.deepseek.com/api_keys>. To use OpenCode Console or another
provider, set the provider first (see [Providers](#providers)); a keyless local
`openai-compatible` endpoint can leave the key field empty but still needs its API URL.

Prefer environment variables or the CLI for automation?

```sh
export DEEPANVIL_API_KEY=sk-...
deepanvil --api-key "$DEEPANVIL_API_KEY"          # not recommended for shared shells
deepanvil --model deepseek-v4-pro
deepanvil --api-key sk-... --base-url https://api.deepseek.com
```

`DEEPANVIL_PROVIDER`, `DEEPANVIL_API_KEY`, `DEEPANVIL_MODEL`, `DEEPANVIL_BASE_URL`,
`DEEPANVIL_MODE`, `DEEPANVIL_REASONING_EFFORT`, and `DEEPANVIL_HOME` override the config
file. Use `/provider` inside the TUI to view, add, or remove provider connections and
fetch their model lists: press `Ctrl+A` (or select `+ Add provider`) to add one (use `Enter` or `Tab`
to move through Name → Kind → API URL → API Key, with `Enter` on API Key saving), `Ctrl+R`
to fetch its models, and `Ctrl+D` to remove it. The Kind field defaults to `auto`: on save,
DeepAnvil recognizes `api.deepseek.com`, `opencode.ai/inference`, and
`opencode.ai/inference/go` from the API URL and uses `openai-compatible` for any other
URL (an API URL is required for `auto`; explicit preset kinds can leave it blank). In the provider list, `Space` enables or
disables the selected provider: the marker is green when enabled and gray when disabled,
and a disabled provider's models are hidden from `/model` (its key and model list stay
saved). After `Ctrl+R`, the model checklist has a **Search models** box: just type part of
a model name to filter the list, use `Space` to toggle the selected model, `Ctrl+A` to
select all/none across the fetched list, and `Enter` to save. Model lists are DeepSeek-only:
fetched model IDs are filtered case-insensitively for `deepseek`, and non-DeepSeek models
are hidden from both `/provider` and `/model` and removed from saved model lists.
Use `/model` to open the model window: it lists enabled models from every enabled
provider with a `provider/model` prefix (for example `opencode/deepseek-v4.1-flash`),
with no prices. `↑`/`↓`/`←`/`→` all choose a model; `Tab` moves to effort and mode.
Selecting a prefixed model switches the active provider and credentials automatically.
Every provider uses the same 1M-token context window.

> **Never paste a secret you do not own into a demo or recording.** The GIF above
> uses a throwaway account and a revoked key.

## Providers

DeepAnvil supports three provider families:

| Provider | `--provider` / `provider =` | Endpoint | Model |
| --- | --- | --- | --- |
| DeepSeek (default) | `deepseek` | `https://api.deepseek.com` or `--base-url` | `auto` / `deepseek-flash` / `deepseek-v4-pro` |
| OpenCode Console (pay-as-you-go) | `opencode-console` | `https://opencode.ai/inference` | default `deepseek-v4.1-flash`, or any Console model ID |
| OpenCode Console Go | `opencode-console-go` | `https://opencode.ai/inference/go` | same Console model IDs with a Go workspace key |
| Any OpenAI-compatible service | `openai-compatible` | your `--base-url` (required) | your model ID (required) |

### OpenCode Console

Create an API key in the OpenCode Console and point DeepAnvil at it:

```sh
export DEEPANVIL_PROVIDER=opencode-console
export DEEPANVIL_API_KEY=oc_sk_...
deepanvil --model deepseek-v4.1-flash

# or per command:
deepanvil --provider opencode-console --api-key oc_sk_... --model deepseek-v4.1-flash
```

For a Go subscription use `opencode-console-go` (or `DEEPANVIL_PROVIDER=opencode-console-go`).
DeepAnvil sends `x-opencode-session` with a stable `ses_...` ID on every Console request
for conversation routing and prompt-cache affinity. Free-tier OpenCode chat models are
not available to external clients; use paid Console credits or Go.

### Any OpenAI-compatible provider

```sh
# Hosted compatible service
deepanvil --provider openai-compatible \
  --base-url https://api.siliconflow.cn/v1 \
  --api-key sk-... --model Qwen/Qwen3-Coder-480B-A35B-Instruct

# Local endpoint (Ollama, vLLM, LM Studio): no key required
deepanvil --provider openai-compatible \
  --base-url http://localhost:11434/v1 --model qwen3-coder
```

DeepAnvil sends standard Chat Completions requests for `openai-compatible`: no
DeepSeek-only `thinking`, `reasoning_effort`, or `reasoning_content` fields, and no empty
`tools` array. Streaming, tool calls, `reasoning`/`reasoning_content` display, and usage
counting work through the same SSE parser as the DeepSeek provider. Every provider
defaults to the same 1M-token context window unless you set `[model_runtime]
context_window` or `[models."<id>"] context_window`.

In `~/.deepanvil/config.toml`:

```toml
provider = "opencode-console"      # or opencode-console-go, openai-compatible, deepseek
# model = "deepseek-v4.1-flash"
# base_url = "https://example.test/v1"  # required for openai-compatible
# enabled_models = ["deepseek-v4.1-flash"]  # models enabled for the model window
# api_key = "..."                   # prefer DEEPANVIL_API_KEY or auth.json
```

HTTP clients honor the operating system proxy configuration (macOS/Windows) as well as proxy
environment variables, so third-party endpoints work when the browser needs a proxy.

Multiple providers are stored in `~/.deepanvil/providers.toml` (connection IDs, resolved
kinds, base URLs, enabled models, and an optional `enabled = false` flag), while keys
live in `~/.deepanvil/auth.json` under `provider:<id>`. The `/provider` form's `auto`
kind is resolved at save time into one of the concrete stored kinds. Model IDs in the
picker and config use the `<provider-id>/<model-id>` form; disabled providers are
omitted from `/model`, and only model IDs containing `deepseek` (case-insensitive) are
offered in `/provider` and `/model`.

`deepanvil doctor` reports the active provider, resolved model, and endpoint, and
`deepanvil doctor --online` checks the provider's models endpoint (`GET /models` for
DeepSeek/generic, `GET /v1/models` for Console). `deepanvil blueprint` includes the
provider and endpoint in its read-only contract. The full Console-integrated OAuth flow,
workspace policies, and MCP/skills sync from `@opencode/console setup` are not part of
this API-key integration.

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
deepanvil --provider opencode-console --model deepseek-v4.1-flash  # OpenCode Console
deepanvil --provider openai-compatible --base-url http://localhost:11434/v1 --model qwen3-coder
deepanvil blueprint                               # show the provider, context, tool, and sandbox contract
deepanvil blueprint --json                        # same contract as stable JSON for CI
deepanvil mcp add <name> -- <command> [args...]   # register a stdio MCP server
deepanvil acp                                     # Agent Client Protocol over stdio
deepanvil app-server                              # JSON-RPC app protocol over stdio
deepanvil daemon / attach / acp-bridge            # shared sessions over a local socket
deepanvil workflow list                           # inspect local workflows
```

### The terminal UI

Run `deepanvil` in a project. The first run asks you to trust the folder, then to save
your provider API key + API URL and optionally fetch/enable provider models. After that:

- **Mention and command.** `@` mentions files, skills, plugins, and MCP resources;
  `$` inserts a skill; `/` opens the command menu; `?` lists every key. `/provider`
  opens the multi-provider manager to add/remove providers and fetch model checklists.
  `/model` opens the model window with every enabled model prefixed `provider/model`
  (for example `opencode/deepseek-v4.1-flash`) and no price labels.
  `Ctrl+V` attaches a clipboard image on terminals that support bracketed paste.
- **Forge identity.** The default TUI uses DeepAnvil's ember-on-graphite palette and an
  animated pixel forge welcome mark; `solarized` and `catppuccin` remain available.
  Set `DEEPANVIL_COLOR=truecolor`, `256`, `16`, or `none` to pin the render level in
  recordings, CI snapshots, or terminals that advertise their palette poorly.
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

- **Blueprint inspection.** `deepanvil blueprint [--json]` is a local, read-only kernel
  report for the workspace: routed model, reasoning effort, context window, reply
  reserve, soft/hard compaction watermarks, post-compaction target, the full tool
  catalog, and the OS sandbox enforcement decision in one deterministic output.
- **DeepSeek-native loop and compatible transports.** DeepSeek uses Chat Completions with
  SSE streaming, replays `reasoning_content` across tool turns, and keeps the prompt
  prefix append-only so prefix-cache hit rates stay high through multi-turn loops,
  compaction, and resume. OpenCode Console adds a stable session header for gateway
  routing and cache affinity; `openai-compatible` uses standard Chat Completions tool
  calls. Default reasoning effort is `max`; choose `low`, `high`, or `max` for DeepSeek.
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
| `deepanvil-provider` | Provider transport: DeepSeek native loop plus OpenCode Console and OpenAI-compatible Chat Completions, retries, compaction, pricing |
| `deepanvil-platform` | OS abstractions, process launch, filesystem primitives |
| `deepanvil-approval` | Permission rules, modes, and grant evaluation |
| `deepanvil-mcp` | MCP client, transports, registry, OAuth |
| `deepanvil-rewind` | Content-addressed file checkpoints and restore journals |
| `deepanvil-file-search` | Incremental fuzzy file search and mention indexing |
| `deepanvil-computer-use` | macOS accessibility and screen control driver |
| `deepanvil-windows-sandbox*` | Windows AppContainer sandbox and setup helpers |

All workspace crates use the `deepanvil-*` prefix, matching the user-facing `deepanvil`
binary and configuration. Project state lives in `.deepanvil/`, and the default home
is `~/.deepanvil`.

## Configuration

User configuration is `<home>/config.toml` (normally `~/.deepanvil/config.toml`).
Trusted projects may add `.deepanvil/config.toml`, `AGENTS.md`, `.deepanvil/skills/`,
`.deepanvil/agents/`, and `.deepanvil/workflows/`. Project files are stripped of execution
authority (mode, permission rules, MCP servers, hooks, external tools, budgets) before
merge; those settings come only from user-owned configuration.

```toml
provider = "deepseek"              # deepseek | opencode-console | opencode-console-go | openai-compatible
model = "deepseek-v4-pro"          # or "deepseek-flash" (default for deepseek)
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
release. See [CHANGELOG.md](CHANGELOG.md) for the full list (21 releases from
`v0.1.0` through `v1.0.1`) and [GitHub Releases](https://github.com/Chuanhui-Zheng/DeepAnvil/releases)
for notes and source archives.

## License

MIT. See [LICENSE](LICENSE). Copyright (c) 2026 Chuanhui Zheng. See
[NOTICE](NOTICE) and [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for how the
harness is put together.
