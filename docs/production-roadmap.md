# DeepAnvil Production Roadmap

> Goal: evolve DeepAnvil into a production-grade DeepSeek-native agent runtime.
> Reference implementations: Codex CLI, Claude Code, and the current DeepAnvil codebase.

Last updated: 2026-09-09

The unpublished DeepSeek-native capability slice extends the existing remote
summary path with [cache-aware hierarchical compaction](reports/2026-09-09-cache-aware-compaction.md),
adds [file-defined subagents](subagents.md), and introduces opt-in
[local shared ACP sessions](acp-daemon.md). Persistent output offset polling is
specified in [ADR 0006](architecture/adr/0006-unified-exec-terminal-service.md).
Implementation evidence and remaining verification work are tracked in
[the delivery plan](superpowers/plans/2026-09-09-deepseek-agent-capabilities.md);
these changes have not been released as a new patch version.

The v0.4.0 release adds complete image input across every model selection: TUI
clipboard images, dragged or pasted image paths and `file://` URLs, `@file`
image mentions, and ACP image blocks all enter the same typed runtime surface.
The vision model consumes images directly; `auto`, Pro, and Flash persist a
task-aware vision analysis before the selected coding model continues.
Clipboard reads run off the renderer thread, `[Image #N]` attachments are
atomic, paste-before-send ordering is fenced, and queue editing or rejected
submissions restore the image bytes. Composer previews and message-area
thumbnails open into a zoomable, pannable viewer using terminal-compatible
true-color cells. Native macOS, Linux, Windows, and WSL paths are covered; SSH
without a graphical clipboard uses a remote image path. The same release
completes the `ThreadActor` controller split and gives each compacted context
epoch a stable `ContextWindowId`.

The v0.3.25 release publishes the checkpointable child-agent continuation
lineage together with the runtime-owned durable prompt queue and Codex-style
Goal paste materialization. Queue admission, pause/start control, dispatch,
recovery, rejection, and terminal projection now share one durable revisioned
model across TUI, ACP, JSONL, and Headless. Queue editing uses a
revision-checked runtime delete, failed admission restores the complete prompt,
and previews stream into a bounded 256-character prefix instead of copying a
queued 1 MiB body on every frame. The TUI preserves large ordinary chat paste
bodies behind compact chips and enforces the 1 MiB expanded-input limit without
writing files. `/goal` set and edit actions retain draft paste
identity through the asynchronous action boundary, write only active pastes to
`DEEPANVIL_HOME/attachments/<uuid>/pasted-text-N.txt`, and move objectives above
4000 characters into `goal-objective.md`. Path checks confine managed files to
the current attachment directory; uncommitted failures clean the attempt,
while a committed Goal mutation retains the files it references.

The 2026-08-20 checkpointable child-agent continuation slice gives synchronous
subagents, async worker-owned subagents, and Workflow child agents one
runtime-owned lineage model. UUIDv7 continuation, attempt, prompt, and
checkpoint identities are persisted with revision CAS and lease-epoch fencing.
Each safe checkpoint contains the normalized non-system conversation, reasoning
and tool terminal facts, summary state, bounded internal context, budget usage,
turn cursor, compatibility digest, and a canonical payload digest. Resume
rebuilds the current system prompt, restores those durable facts, and appends a
new user prompt; it never restores a Rust future, thread stack, or process.

Tool dispatch persists its replay boundary before execution. `SafeToRetry` and
keyed-idempotent calls can recover from the preceding checkpoint, while an
`IndeterminateAfterStart` call blocks automatic replay until a later safe
checkpoint covers its observed terminal result. Expired owners are reconciled
before legacy active-task recovery: a safe checkpoint becomes `Suspended`, and
an owner without a safe replay boundary becomes `Indeterminate`. Async task and
continuation leases renew under the same owner fence, stale workers cannot
commit checkpoints or terminals, and worker-spawn failures settle prepared
attempts without consuming a resume opportunity.

Workflow completed-result caching remains the first resume fast path. A failed
or interrupted Workflow child with a compatible safe checkpoint resumes the
same child conversation; incompatible context and indeterminate side effects
fail closed instead of entering transient retry. Task summaries and
`subagent_status` publish the same continuation id, attempt id, checkpoint id,
resumable, and indeterminate fields to TUI, ACP, JSONL, and headless consumers.
Worktree continuation inherits the recorded path only if it still exists and
never silently creates a replacement. Retryable resumable Workflow attempts
retain that path until the continuation settles, so a clean worktree is not
removed before the next attempt can resume it.

The 2026-08-18 Durable Interaction Broker completion closes the pending-store
deletion gate. Tool Approval, Permission Request, User Input, and MCP
Elicitation now pass the complete TUI, ACP, JSONL, and Headless 4×4 matrix.
Stable route epoch, response token, grant, and operation fence selectors are
exact and fail closed. Tool Approval records an `InvocationStarted` receipt;
Permission retries only before the protected side effect; and answered User
Input and MCP interactions resume through stable durable continuation
operations. Missing, executing, unsafe, unsupported, and stale-context cold
recovery durably fail closed. The `RuntimePendingInteractionStore` source file,
its crate export, and `with_pending_interactions` compatibility builder are
deleted, with zero old symbols in production or test source. The validator,
runtime all-targets checks, and TUI checks pass. This is a breaking Rust source
API removal for callers of the former compatibility module or builder.

The 2026-08-10 headless resume slice makes "restore a headless execution" a
first-class CLI capability, following Codex's `exec resume` design while keeping
DeepAnvil's typed termination and durable session identity. `deepanvil exec` now accepts
a `resume` subcommand: `deepanvil exec resume <SESSION_ID> [PROMPT]...` continues
the saved conversation by id, prefix, or `latest`, and
`deepanvil exec resume --last [PROMPT]...` picks the most recent recorded session.
The shared run options (`--provider`, `--output-format`, `--cwd`, `--mode`,
`--model`, `--api-key`, `--base-url`, `--verifier`, `--max-budget`) are global
flags that apply in either position, and combining the subcommand with
`--resume`/`--fork`/`--continue` is rejected. The original session record is
immutable: resume appends to the same transcript with a fresh budget scope, so
the previous run's consumption records stay durable while the new invocation
owns its own `max_budget` accounting. On headless exit, `session.completed`
now carries the durable `session_id` when history was recorded (JSONL mode),
and text mode prints `To continue this session, run: deepanvil exec resume
<session-id>` for every non-success terminal — so a budget-exhausted run (exit
code 4, `status=budget_exhausted`) is visibly distinct from a failure and tells
the caller exactly how to continue. This changes no persisted transcript
schema and no server protocol.

The same line adds Claude Code's message-boundary restore: `--resume-at
<MESSAGE_ID>` (on both the `resume` subcommand and `--resume`/`--continue`)
restores the conversation only up to a persisted conversation item id — the
durable boundary — so a later prompt cannot replay uncommitted work past a
chosen point; unknown boundaries fail closed. It also adds Grok-style budget
scope separation at the checkpoint level: when a headless session stops at
`budget_exhausted`, the runtime persists a typed `session.checkpoint` record
(status, reason like `max_inner_turns`/`cost_budget_exhausted`, aggregate
budget consumed, the last committed message id, the current task plan, and
`resumable: true`) before the terminal projection, so the resume command can
start from the last committed boundary with a new budget. Uncommitted tool
calls are still distinguished on restore via the existing indeterminate
compatibility repair — DeepAnvil promises resumable, not exactly-once, execution.
Conversation rewind is supported through `--resume-at`; file rewind is
explicitly not promised because DeepAnvil does not snapshot external workspace
state (Grok's principle: only restore durable facts, never pretend external
side effects are rewindable).

The 2026-08-10 P2.4 prompt-cache identity slice now canonicalizes DeepSeek
plain and beta-strict tool payloads by name before the 128-tool cap, and derives
a versioned, domain-separated SHA-256 checkpoint from the actual lowered
messages, primary tool payload, endpoint, model, and reasoning mode. Runtime
history appends the content-free `provider.prompt_cache_checkpoint` record only
for real DeepSeek turns immediately before dispatch; transcript restoration and
fork initialization ignore it. Focused provider/runtime tests cover permutation,
prefix extension, changed system/tools, serialization privacy, round-trip
recovery, and fork isolation. The latest credential-gated verifier completed
two real requests with `second cache_tokens=1024` (the first also reported
`cache_tokens=1024` because the remote prefix was already warm), confirming a
non-zero DeepSeek cache hit without exposing credentials.

Current baseline: v0.4.3 shows the running queue task in the TUI queue
preview and auto-queues submissions made while the session is busy,
routing them through the durable prompt queue instead of failing the
handoff, with queue interactions wired into the hosted controller.
v0.4.2 indexes surface commit batches by id so
recovery of long recorded surface logs scales linearly instead of
quadratically, with a bounded-time regression gate. v0.4.1 batches
provider step commits with deferred
surface refresh, caches token counts, shards the reducer state, and
coalesces consecutive delta events before renderer dispatch; it also
hardens sandbox metadata handling so symlinked or forged metadata roots
cannot widen grants, and classifies workflow active state by exclusion.
v0.4.0 adds DeepSeek vision and the complete TUI/ACP image
input path, completes the focused `ThreadActor` controller split, and adds
stable context-window epochs. v0.3.26 makes the unsandboxed shell permission an
explicit, reusable, session-scoped capability: the turn permission overlay
carries it with merge, delta, and apply semantics, bash consumes it before
prompting, grants are recorded only on allow, and session-scope allow
responses persist it into thread settings and JSONL metadata so recorded
sessions restore it into every new turn without re-asking. It builds on
v0.3.25's checkpointable child-agent continuation,
runtime-owned durable prompt queues, and Codex-style Goal paste
materialization. v0.3.25 builds on v0.3.24's durable four-interaction broker and
v0.3.23's thread-owned interactive `exec_command` and
`write_stdin` sessions with optional PTY, raw control input, bounded output,
task-based process-tree control, and a single-owner background supervisor that
settles natural exits and external stop requests without another poll. It also
injects exactly-once bounded completion notices before the next model turn
unless the terminal result was already observed. This builds on v0.3.22's
interactive configuration, structured question dialog, and terminal-native
composer editing; v0.3.21's explicit TUI state ownership and legacy task
recovery; and v0.3.20's bounded,
project-scoped automatic memory, v0.3.19's bounded release gate, v0.3.13's
headless resume, and v0.3.12's runtime-owned Side Conversations. Prior releases
added v0.3.8's remaining-context
visibility, one-to-one
compaction replay, pending-steer recovery, durable paged subagent results,
proactive background-task completion notices, stdio MCP reconnect, stale
JSONL event-sequence writer rejection, and run-level workflow token budgets.
It also adds the searchable `/skills` picker and makes slash settings read the
committed runtime state. These changes build on v0.3.7's explicit
delegation-policy inheritance, cross-process transcript write serialization,
durable retry and truncation diagnostics, revision-safe TUI projection,
ordered assistant stream replay, and full task-registry publication before
session completion on headless and interactive surfaces, plus native Windows x64 and ARM64 support across the
CLI, TUI, shell sessions, sandboxing, update flow, persistence, npm packages,
release archives, and CI. Shell resolution preserves PowerShell 7, Windows
PowerShell, cmd.exe, and explicit Git Bash dialects. PowerShell 7 is discovered
from both `PATH` and its standard installation directory; restricted sessions
fall back to cmd.exe rather than running Windows PowerShell 5.1 in AppContainer
ConstrainedLanguage. ConPTY owns interactive terminal I/O and resize; Job
Objects own process-tree cleanup; AltGr and clipboard input follow Windows
behavior.

The current unreleased session-picker line uses a paginated, searchable SQLite
summary index. Its filesystem boundary admits only regular `.jsonl` and
`.jsonl.zst` transcripts, never follows symlinks, and evicts indexed paths that
become non-regular. History readers also open no-follow/nonblocking handles and
verify the resulting handle is regular, so a concurrent FIFO replacement cannot
stall a picker or transcript read. Stateless server checks distinguish recorded
catalog/transcript state from the empty index infrastructure created by listing.
This changes no public protocol, SQLite schema, or persisted transcript format.

The v0.4.4 TUI state-owner convergence slice completes the last large local
state boundary left after the renderer, input, interaction, queue, projection,
and runtime-controller work. `protocol.rs` now owns `TuiEvent`, `UserAction`,
interaction keys/responses, lifecycle values, and attachment values;
`state_reducer.rs` owns `AppState::update` and event-dispatch helpers;
`TranscriptState`, `InteractionState`, and `ViewportState` own only fields with
independent invariants. `AppState` remains the composition root for cross-owner
transitions, while `types.rs` is reduced to aggregate construction, shared
operations, and common types without compatibility re-exports. Owner-specific tests move
with those modules, leaving the state integration suite for lifecycle and
projection behavior that genuinely crosses owners. New contributors should
start from the owner module named by the invariant they are changing, not from
the aggregate.

The current TUI convergence slice gives input-history persistence and
draft-restoring recall one module owner. `AppState` remains the single aggregate
fact source for the history vector, navigation cursor, and saved draft; only the
local I/O and state-transition policy move out of `types.rs`. Key routing,
history JSONL, CLI, server/JSONL, and session persistence behavior remain
unchanged.

The next TUI convergence slice gives queued follow-up facts one private
`QueuedSubmissionState` owner in `queued_input.rs`. The pending FIFO, in-flight
admission fence, autosend flag, last error, and next id now change only through
owner transitions; channel dispatch remains in `queued_input_actions.rs`, while
`AppState` still coordinates global status, transcript projection, input-history
recording, and typed `UserAction` construction. The UI reads a bounded owned
preview rather than the queue. Queue state remains intentionally process-local,
so restart begins empty and makes no durability or exactly-once claim. TUI key
flows, runtime events, CLI, server/JSONL, and persisted formats are unchanged.

The edit-highlight convergence slice gives workspace/theme configuration,
worker runtime, pending-job coordination, applied revision styles, and test
hooks one private `EditHighlightState` owner in `edit_highlight.rs`. AppState
still owns transcript messages, revision advancement, and render-cache
invalidation; the renderer receives only an immutable applied-style projection.
Runtime replacement raises a shutdown fence, closes the job sender and result
receiver, then joins its bounded worker before returning. The fence is checked
before and during queue coalescing, so reconfiguration cannot leave an unowned
old worker, drain a queued backlog, or publish its derived styles later.
Highlight state remains process-local and rebuildable;
ordinary diff rendering is the silent fallback after malformed input, stale
identity, spawn/channel failure, or restart. TUI output, runtime events, CLI,
server/JSONL, and persisted formats are unchanged.

The surface-metrics convergence slice makes the authoritative reducer snapshot
the only production TUI update for usage and context facts. One private
`SurfaceMetricsState` now owns usage, usage revision, context revision, used
tokens, and limit tokens; the duplicate `TuiEvent::UsageUpdated` and
`TuiEvent::ContextUpdated` paths and their `context_observed` arbitration flag
are deleted. Context compaction still constructs its dedicated lifecycle event
before the batch snapshot. The existing manual-compaction delivery boundary
then commits that snapshot before publishing `Compacted` and the terminal event,
so the notice observes the committed metrics. CLI,
server/JSONL, ACP, runtime surface events, and persisted formats are unchanged.

The Goal projection convergence slice makes the authoritative reducer snapshot
the only production TUI update for the committed Goal fact. One private
`SurfaceGoalProjectionState` owns the displayed Goal, its accepted surface
cursor, and presentation deduplication; lower cursors, contradictory equal
cursors, and different incarnations before reset cannot replace it.
`GoalStatus` is presentation-only, while edit, clear, and pause re-read a fresh
post-commit snapshot and prove that it covers the mutation cursor. The granular
`GoalUpdated`/`GoalCleared` events and public mutable `AppState.current_goal`
field are deleted; renderers use the immutable `current_goal()` query. Session
identity, workflow, and operation projection remain the next convergence
boundaries. CLI, server/JSONL, ACP, runtime surface events, Goal persistence,
and persisted transcript formats are unchanged.

The session-identity projection convergence slice makes the authoritative
runtime surface snapshot the only production TUI source for the attached
thread's title and optional recorded session id. One private
`SurfaceSessionProjectionState` owns those facts, the accepted thread cursor,
and once-per-cursor rename/fork presentation. Ephemeral threads keep their
runtime title without pretending to be resumable; lower, contradictory equal,
and cross-thread ordinary projections are rejected before any other snapshot
owner changes. New, resume, fork, and Side transitions publish complete reset
snapshots, while newly started durable threads must pass a snapshot/id preflight
before installation. The granular identity/rename/fork events, public mutable
AppState fields, caller-authored reset titles, and app-loop identity shadow are
deleted; renderers, commands, picker actions, and exit policy use immutable
queries. Operation and live workflow-task projection are completed by the
following slices. CLI, server/JSONL, ACP, runtime surface events, session
persistence, and transcript formats are unchanged.

The foreground and recoverable operation projection convergence slice makes the
authoritative runtime surface snapshot the only production TUI source for the
active and recoverable operation ids. `SurfaceProjectionState` derives
recovery eligibility from `SurfaceSnapshot::recoverable_user_operation()`, and
one private `SurfaceOperationProjectionState` owns both ids with its accepted
cursor. It rejects stale, cross-identity, and contradictory equal-cursor
observations before any projection owner changes; reset validation prevents an
invalid recovery pair from clearing a live session. Recovery prompt visibility
and its notice are presentation effects of an accepted snapshot, so the
granular `RecoveryAvailable` event and mutable AppState operation fields are
deleted. Commands use immutable queries. The following terminal-history slice
admits a strict subset of pre-surface registry rows for recorded threads;
non-recorded, active, approval, failed/retryable, and rich rows remain hidden
and non-actionable instead of adding a TUI cache. CLI, server/JSONL, ACP,
runtime surface events, operation persistence, and transcript formats are
unchanged.

The 2026-08-16 workflow-task projection slice makes the accepted runtime surface
snapshot the only production TUI source for task, workflow, and subagent rows.
`SurfaceProjectionSynced` now carries the one post-commit task replacement;
`WorkflowTasksUpdated`, `WorkflowTaskUpdated`, startup/monitor list duplication,
and registry-derived TUI fallbacks are deleted. Stop, foreground, background
approval, and approval-resolution actions return or publish post-commit snapshots,
and ephemeral Side foregrounding uses the same typed task fence, hydration, and
presentation ownership as recorded sessions. The task panel remains process-local
for sorting, selection, reveal, and foreground return. Active, approval,
failed/retryable, workflow, subagent, shell, and monitor registry-only recovery
remains open and fail-closed. CLI, server/JSONL, ACP, runtime surface events,
task persistence, and transcript formats are unchanged.

The 2026-08-17 legacy terminal-task reconciliation slice adds the first
receipt-backed cold import without reintroducing a TUI registry read. During
recorded-thread startup, `TaskRegistry` holds the session lock while issuing an
opaque digest over sorted eligible rows; the runtime coordinator admits exactly
missing revision-one MainSession rows in Completed, Stopped, or Cancelled state
through one dedicated `TaskPatch::Reconciled` authority. Ordinary actor commits
cannot use that patch, prepared recovery accepts only the same non-actionable
append-only shape, and the reducer cannot omit or change an existing surface
task. Empty and repeated imports consume no reconciliation commit; unreadable
receipts and exhausted bounded ledger retries fail startup without changing the
registry. The TUI receives the result only through `SurfaceProjectionSynced`.
Public task, CLI, server/JSONL, ACP, and persisted schemas are unchanged.

The 2026-08-17 legacy active-task adoption slice closes the safe registry-only
Running MainSession case without fabricating continuation. A locked receipt
authorizes exactly one five-event operation/generation/task/transfer group per
missing row through a dedicated commit authority, but only when the recovered
surface has no existing operation lineage; a legacy row has no operation id and
cannot safely be distinguished from an unmaterialized typed-operation mirror.
The adopted generation is
non-replayable with an unavailable capsule, so existing cold recovery records
`AbortedByRuntimeRestart`; terminal task reconciliation then stops the surface
task before the compatibility mirror changes. Prepared recovery accepts only
the same canonical shape, append failure is bounded and non-mutating, and
repeated restart is idempotent. The TUI still consumes tasks only through
`SurfaceProjectionSynced`. Queued, paused, stopping, approval, failed/retryable,
workflow, subagent, shell, and monitor reconstruction remains the next cold
migration boundary. Public task, CLI, server/JSONL, ACP, surface-event, and
persisted schemas are unchanged.

The 2026-08-16 hosted Goal orchestration ownership slice moves stateless
turn-request construction, typed ordinary-turn dispatch, operation-error
shaping, and Goal lookup/run adapters into `hosted_runtime.rs` and
`hosted_goal.rs`. The controller still owns the action loop, Side/session
attachments, and lifecycle decisions. Runtime-thread installation, shutdown,
preloaded-session clearing, and config updates remain one transaction in the
hosted session lifecycle owner. This changes no runtime surface, persistence,
CLI, server/JSONL, ACP, or user-visible Goal behavior.

The 2026-08-16 hosted session projection ownership slice moves stateless typed
snapshot conversion, attached reset/history publication, runtime-ready
publication, and saved-history eligibility/fallback into `hosted_session.rs`.
The controller still owns thread installation, replacement, shutdown/reaping,
and attachments. This changes no runtime surface, persistence, CLI,
server/JSONL, ACP, or user-visible session behavior.

The 2026-08-16 hosted session lifecycle ownership slice moves hosted thread
startup, replacement preflight, installation, asynchronous reaping, new/fork/
saved-session switching, and saved-session list refresh into
`hosted_session_lifecycle.rs`. The controller still owns event routing,
attachments, the controller loop, and final shutdown. This changes no runtime
surface, persistence, CLI, server/JSONL, ACP, or user-visible session behavior.

The 2026-08-16 hosted settings ownership slice moves settings-intent patch
translation and the attached/unattached settings application transaction into
`hosted_settings.rs`. Live-thread settings still commit through the typed
runtime surface before the effective result is mirrored into TUI config;
pre-thread settings still update only the startup config. The controller keeps
action selection and plan-implementation sequencing. This changes no runtime
surface, persistence, CLI, server/JSONL, ACP, or user-visible settings behavior.

The 2026-08-16 hosted submission ownership slice moves the submitted-turn
transaction into `hosted_submission.rs`: missing-thread startup, readiness
publication, bound-mention expansion, queued rejection identity, ordinary or
Goal-aware typed dispatch, and the existing desktop completion notification.
The controller keeps action selection, Side/config selection, queued-input
scheduling, plan gating, and final shutdown. This changes no runtime surface,
persistence, CLI, server/JSONL, ACP, or user-visible submission behavior.

The 2026-08-16 hosted latest-active Goal recovery ownership slice moves the
candidate-session recovery transaction into `hosted_session_lifecycle.rs`.
Latest active Goal discovery, transcript loading, candidate runtime startup,
typed Goal validation, old-thread retirement, config/preloaded mutation,
recovered-approval publication, and continuation launch remain one ordered
transaction. The controller still chooses when Goal resume runs and owns
attachments, action routing, and final shutdown. This changes no runtime
surface, persistence, CLI, server/JSONL, ACP, or user-visible Goal behavior.

The 2026-08-16 hosted Goal action ownership slice moves the six show/set/edit/
clear/pause/resume transactions into one `hosted_goal.rs` entry point. The
controller now maps existing `UserAction` variants into a crate-private command
without copying Goal state. Thread startup, runtime-ready and notice ordering,
committed projection publication, latest-active recovery delegation, and
Goal-run error shaping remain unchanged. The controller still owns Side
restrictions, action selection, attachments, and final shutdown. This changes
no runtime surface, persistence, CLI, server/JSONL, ACP, or user-visible Goal
behavior.

The 2026-08-16 hosted session action ownership slice moves the eight new/fork/
resume/rename/archive/delete session transactions into one
`hosted_session_lifecycle.rs` entry point. The controller maps the existing
`UserAction` variants into a crate-private command while candidate preflight,
thread replacement, attachment rotation, reset/history projection, picker
refresh, and current-session protection remain one lifecycle-owned sequence.
Side switching and final controller shutdown stay in `app.rs`. This changes no
runtime surface, persistence, CLI, server/JSONL, ACP, or user-visible session
behavior.

The 2026-08-16 hosted Side action ownership slice moves Side start/toggle/close
into one `hosted_side.rs` entry point. Candidate startup and rollback,
ephemeral config, attachment rotation, reset/history projection, deferred
parent event replay, background presentation rebind, and bounded child
shutdown now stay with the existing Side parent owner. The generic attached
sender rotation helper moves to `attachment_routing.rs`, avoiding a new
production dependency cycle with session lifecycle. This changes no runtime
surface, persistence, CLI, server/JSONL, ACP, or user-visible Side behavior.

The 2026-08-16 hosted context action ownership slice moves Remember, Compact,
and Backtrack into one `hosted_context.rs` entry point. Recorded-thread startup,
runtime-ready publication, memory/pin partial-success ordering, manual
compaction error shaping, and restored-prompt translation now stay together
while typed runtime surface actions remain the only mutation authority. This
changes no memory/transcript schema, runtime surface, persistence, CLI,
server/JSONL, ACP, or user-visible context behavior.

The 2026-08-16 hosted workflow action ownership slice moves saved-workflow
launch into one `hosted_workflow.rs` entry point. Hosted thread startup and
title selection, readiness publication, typed launch rejection, immediate
success completion, and desktop-notification policy now stay together while
workflow admission, task state, and terminal notifications remain runtime-owned.
This changes no workflow schema, runtime surface, persistence, CLI,
server/JSONL, ACP, or user-visible workflow behavior.

The 2026-08-16 hosted operation recovery ownership slice moves explicit
ResumeOperation and CancelOperation transaction shaping into one
`hosted_operation.rs` entry point. The controller now maps the existing
operation id into a crate-private command; missing-thread rejection and
immediate typed-action failure prefixes stay unchanged. Recovery admission,
stale fencing, cancellation, terminal settlement, waiters, retries, timeouts,
disconnects, and restart remain runtime-owned. This changes no operation
schema, runtime surface, persistence, CLI, server/JSONL, ACP, or user-visible
recovery behavior.

The 2026-08-16 hosted plan implementation ownership slice moves the ordered
approved-plan transaction into one `hosted_plan.rs` entry point. The existing
approval mode commits through `hosted_settings` before
`PlanImplementationStarted`, and the original prompt then enters
`hosted_submission`; settings rejection releases the dispatcher-prearmed
activation without claiming implementation began. The controller now only maps
the existing user action. This changes no plan prompt, settings or operation
authority, runtime surface, persistence, CLI, server/JSONL, ACP, or user-visible
plan behavior.

The 2026-08-16 hosted task action ownership slice consolidates task stop,
foreground return, and background approval resolution in
`background_tasks.rs`. The controller now only maps the existing user actions;
task/interaction fences, response routing, operation presentation, retries,
timeouts, and terminal settlement remain runtime-surface owned. Denied or
failed background approval paths now release the dispatcher-prearmed surface
activation, preventing an idle interrupt from leaking into the next operation.
This changes no task or interaction schema, persistence, CLI, server/JSONL,
ACP, or public API.

The 2026-08-16 pending interaction input admission slice keeps foreground
user/MCP answers on their prioritized runtime response path while repairing
renderer preflight. Waiting answers now bypass slash-command execution, MCP
Form JSON is validated before optimistic state cleanup, and URL mode retains
its private projection so empty acceptance can submit `{}`. Invalid JSON keeps
the exact pending interaction and composer available for retry. Runtime
interaction fencing, response mutation, retries, disconnect handling, and
terminal settlement remain unchanged; no action/event, persistence, server,
ACP, CLI, or public API changed.

The 2026-08-16 interaction response acknowledgement slice closes the remaining
renderer loss window after local input admission. The prioritized dispatcher
publishes a bounded non-blocking crate-private committed/stale/failed receipt, while the
frame loop retains at most one key-matched pre-expansion composer snapshot.
Runtime/uncommitted failures restore the exact pending key, MCP mode, visible
text, mentions, paste payloads, and atomic skill tokens; committed, stale,
newer-interaction, terminal, and reset paths retire the snapshot. Runtime
interaction mutation/fencing and all action/event, persistence, server, ACP,
CLI, and public API contracts remain unchanged.

The 2026-08-16 renderer runtime-event ownership slice gives attachment
admission, deferred initial-prompt consumption, special renderer event routing,
and mention-search synchronization one `RendererRuntimeEventOwner`. The frame
loop still owns terminal/input scheduling and drawing, while
`runtime_event_actions` remains the admitted-event reducer. Stale attachments
cannot consume the deferred prompt or mirror settings; the first admitted
history event still hydrates before submitting that prompt exactly once.
Mention workers retain their existing generation fences and shutdown path.
This changes no runtime surface, event/action payload, persistence, CLI,
server/JSONL, ACP, public API, or visible TUI behavior.

The 2026-08-16 renderer frame ownership slice gives frame timing,
edit-highlight admission, animation and copy-notice coordination, resume
redraw, bounded input/runtime iteration scheduling, clipboard consumption,
pending terminal presentation output, drawing, and successful-draw
acknowledgement one `RendererFrameOwner`. Input wake and routing,
runtime-event reduction, terminal lifecycle, and hosted runtime shutdown keep
their existing owners. The 16/80 ms cadences, batch limits, best-effort title
and notification output, final copy-notice redraw, and draw-error dirty-state
behavior remain unchanged. No runtime surface, event/action payload,
persistence, CLI, server/JSONL, ACP, public API, or visible TUI behavior
changed.

The 2026-08-16 terminal session startup ownership slice gives terminal/input
assembly and its pending-to-activated transition one `PendingTerminalSession`
owner. Input probing and terminal lease acquisition still precede hosted-agent
startup; ratatui construction and the startup clear still happen only after the
agent is ready. Agent-startup failure still finishes pending input with the
same error precedence. Initial title/draw and exit cleanup remain in
`presentation.rs`, while qwertty modes, signals, leave, and join remain in
`input_runtime.rs`. No runtime surface, event/action payload, persistence,
CLI, server/JSONL, ACP, public API, terminal escape sequence, or visible TUI
behavior changed.

The 2026-08-16 renderer input-wake ownership slice gives renderer-side input
receiver ownership and the terminal suspend/resume handshake one
`RendererInputWakeOwner`. The existing biased control/focus/ordinary priority,
64-event ordinary cap, pointer-motion filter, suspend acknowledgements,
repeated-suspend handling, resume callback, and exact disconnect errors remain
unchanged. `input_wake.rs` keeps the stateless selection primitive,
`RendererFrameOwner` keeps resume rendering, and `app.rs` keeps semantic
scroll/focus/paste/resize/mouse/key routing. No runtime surface, event/action
payload, persistence, CLI, server/JSONL, ACP, public API, terminal escape
sequence, or visible TUI behavior changed.

The 2026-08-16 renderer input-routing ownership slice gives semantic scroll,
focus, insert-escape, paste, resize, mouse, synthetic-Enter, and real-key
sequencing one `RendererInputRouter`. The existing low-level action modules
still own their policies, while `app.rs` keeps input coalescing, interaction
acknowledgements, mixed input/runtime iteration, frame presentation, terminal
cleanup, and hosted runtime shutdown. Short-circuit order, timestamps, clear
errors, exit codes, collaborators, input priority/capacity, terminal behavior,
and visible shortcuts remain unchanged. No runtime surface, event/action
payload, persistence, CLI, server/JSONL, ACP, or public API changed.

The 2026-08-16 renderer interaction-acknowledgement ownership slice gives the
renderer-side acknowledgement receiver, non-blocking FIFO drain, and
non-empty batch result one `RendererInteractionAckOwner`. The dispatcher keeps
bounded production and overflow policy, `runtime_event_actions.rs` keeps every
single-ack state/composer/Vim/status effect, and `app.rs` still marks the frame
dirty once for each non-empty batch. Capacity, payloads, reducer behavior,
frame scheduling, shutdown, protocol, persistence, and visible TUI behavior
remain unchanged.

The 2026-08-16 renderer runtime-inbox ownership slice gives the bounded
runtime-event receiver, borrowed non-blocking FIFO iterator, and explicit
pre-agent close boundary one `RendererRuntimeInboxOwner`. Frame scheduling
still processes input before runtime events with the same 256-event cap;
`RendererRuntimeEventOwner` still owns attachment admission, event effects,
mention synchronization, and mention-worker shutdown. Terminal cleanup still
precedes mention shutdown, inbox close still releases capacity-blocked
producers before agent shutdown, and all event/action, protocol, persistence,
server, ACP, public API, and visible TUI behavior remain unchanged.

The 2026-08-16 renderer iteration-event routing ownership slice gives the
typed input-vs-runtime branch and its exact result translation one
`RendererIterationEventRouter`. Input events still delegate once to
`RendererInputRouter` with the same timestamp and terminal-clear callback,
including unchanged exit codes and `io::Error` propagation. Runtime events
still delegate once to `RendererRuntimeEventOwner` and continue with
`Ok(None)`. `RendererFrameOwner` keeps input-first ordering, batch limits,
and iteration short-circuiting. At that slice boundary, the outer loop still
kept composer synchronization, exit handling, presentation, and shutdown; the
following renderer-loop slice moves only that foreground sequence. No
event/action, runtime surface,
persistence, server, ACP, public API, or visible TUI behavior changed.

The 2026-08-16 renderer-loop ownership slice gives the complete foreground
iteration cycle one `RendererLoopOwner`. It preserves expired insert-escape
flush, frame preparation, prioritized input/resume, acknowledgement draining,
input-first mixed dispatch with the same 256-event runtime cap, composer
synchronization, exit-before-presentation, clipboard output, pending terminal
output, and drawing in their exact order. `app.rs` retains initial title/draw,
terminal cleanup, mention-worker shutdown, inbox close, and hosted-agent
shutdown. The resume helper is generic only across the existing crate-private
ratatui backend boundary so the owner is exercised with `TestBackend`. No
event/action, runtime surface, persistence, server/JSONL, ACP, public API,
terminal escape, or visible TUI behavior changed.

The 2026-08-15 plan-panel ownership slice moves only process-local TUI
presentation facts behind one private `PlanPanelState`: the live structured
plan and its failed-update marker. Existing `PlanUpdated` and legacy
`HistoryLoaded.plan` payloads remain the inputs because legacy structured-plan
hydration has not moved into the runtime surface. This deliberately changes no
runtime plan persistence, history format, surface projection, protocol, or
renderer behavior.

The 2026-08-15 workflow-panel ownership slice moved task-row presentation and
selection behind one private `WorkflowPanelState`; its earlier wording about
full/single-task event inputs is superseded by the 2026-08-16 snapshot-only task
projection slice above. The panel still owns sorting, selected-id retention,
background/approval reveal, and foreground-return effects, while cold legacy
registry reconciliation remains outside the TUI boundary.

The 2026-08-15 Side background reentry slice keeps attachment rotation strict
while restoring the active Side task panel after a return from main. Parent to
Side activation still retires the previous Side sender and publishes its reset
and history before accepting new events. It then replaces only the presentation
monitor for each live runtime-owned background operation with one bound to the
new attachment. The task remains backgrounded, stale output remains fenced, and
explicit foreground control is unchanged; no runtime ownership, protocol, or
persisted data changes.

The Windows sandbox uses restricted tokens or AppContainer according to the
requested filesystem and network policy. The PowerShell installer verifies the
release checksum, installs the runner and setup helper, and can provision,
repair, or remove a workspace capability receipt. Missing setup and unsupported
domain-restricted network policy fail closed. Atomic replacement and OS locks
cover the runtime's durable stores, while native x64 and ARM64 runners execute
platform contracts and the full workspace test suite.

Historically, the 2026-08-07 TUI single-surface interaction slice removed the
process-local TUI interaction broker, four legacy interaction adapters, and the
legacy hosted turn runner. Production turns and interaction tests now use the
typed runtime surface and its supervised presentation control. The 2026-08-08
runtime pending-store slice removed that process-local map from `RuntimeHost`
ownership.
At that checkpoint, the public store and `with_pending_interactions` builder
remained as documented, source-compatible no-op shims pending legacy caller
migration and durable broker recovery evidence. That compatibility state was
superseded by the completed 2026-08-18 deletion.

The historical 2026-08-10 pending-store gate audit confirmed the first two
ownership and recovery conditions, but did not delete the shim: legacy
`HostedTurnRequest`/Goal continuation workers were still production paths used
by TUI, ACP, and controller code, and `cargo-semver-checks` was unavailable in
that checkpoint's environment. The report at
`docs/reports/2026-08-10-pending-store-deletion-gate.md` now records the
superseding 2026-08-18 completion and breaking API impact.

The 2026-08-08 Goal interaction-settlement slice keeps TUI approval semantics
typed across the runtime-to-Goal boundary. Allow executes the approved tool and
settles the operation and outer turn once. Deny persists `ApprovalRequired`,
performs no tool side effect, leaves no in-flight run, and requires explicit
resume with a fresh run, operation, and interaction fence. Operation and durable
Goal usage now share one rounded micro-dollar conversion, while the surface Goal
accumulates outer-turn deltas to remain consistent with SQLite across resume.
This changes no CLI, TUI, server JSONL, or persistence schema.

The 2026-08-13 auto-memory v2 slice supersedes the earlier synchronous
final-response append. A durably successful verified root turn now enqueues an
idempotent project job; a session-owned cancellable worker leases and retries
jobs, strictly parses typed candidates, and commits an atomic authoritative
JSONL ledger plus repairable Markdown and SQLite FTS5 projections. New turns
retrieve only bounded relevant candidates with provenance as non-transcript
internal context; stale or corrupt indexes rebuild from the ledger and any
index error falls back to lexical recall.
Exact turn evidence survives provider suspension and process restart through
durable `turn_id` records. Manual `/remember` remains a separate fact source,
and `auto_memory = false` disables automatic capture and recall.

The 2026-08-09 TUI terminal-wait slice now carries a one-shot process-local
cancellation signal through the runtime surface. Runtime-owned terminal waiters
are retired as typed `WaitCancelled` results, terminal commits retain precedence,
and the TUI cancels and joins every waiter before background handoff, projection
failure, subscription sealing, or recovery failure returns. Existing convenience
waiters remain uncancelled and source-compatible; no operation state, persistence
record, or external protocol changed.

The 2026-08-09 MCP SSE wire slice adds socket-level coverage for unhandled
elicitation decline, malformed-request `-32602` responses, and cancellation while
the elicitation response POST is held open. Fixtures verify original request ids,
peer closure, and final tool results while preserving the existing bounded
single-response path for initialize, list, and resource methods.

The 2026-08-08 headless trajectory contract now exercises the existing default
`128` inner-turn boundary through the real `deepanvil exec` binary. A repeated-tool
run emits exactly 128 admitted turns and tool terminals, returns exit code `4`
with one `session.completed(status=budget_exhausted)`, and persists the same 128
flattened tool-terminal records without inventing an unadmitted 129th call. The
fixture and contract use the existing controller, JSONL sink, and SessionWriter
owners; no second trajectory source or protocol shape was added.

The follow-up headless projection contract now compares the ordered streamed and
persisted terminal tuples (`id`, `status`, `kind`, `exit_code`) for every one of
those 128 calls. The real-binary boundary test therefore verifies not only
counts and ids but also that the event and resume projections describe the same
terminal outcomes.

The 2026-08-09 Side Conversation slice adds one runtime-owned, process-local
`EphemeralAttached` child created from an atomic parent snapshot. `/side` opens
the separate transcript, `Ctrl+/` switches between child and parent without
stopping the parent's work, and `Ctrl+C` performs a bounded child shutdown and
join before restoring the parent. Side history, goals, memory, settings, and
tool results never merge into or create a durable parent session. Side runs in
Plan/read-only mode, so it cannot race a running parent with workspace or git
mutations; mutation requests must be performed from main. Parent events remain
observable as typed status while Side is visible, navigation is rejected until
the attached child is closed, and controller shutdown always settles the child
before the parent. A PTY contract exercises open, independent response,
toggle, close, continued parent input, and the single durable-session boundary.

The same release fences TUI provider-response projection by logical turn,
response item id, and channel. Reconciliation removes incomplete assistant and
reasoning tails before replay, preventing an older response or abandoned stream
from replacing the active response after hydration.

Earlier v0.2.56 kept the executable as a thin parser and forwarding layer while
`deepanvil-runtime` and `deepanvil-tui` took ownership of configuration, launch, update,
history, trust, workflow, protocol, and worker behavior. Stateless JSONL turns
settle through the runtime without a persisted thread, and macOS Seatbelt uses
parameterized path rules with fail-closed enforcement.

Earlier v0.2.52 separates Goal continuation admission from
cross-turn progress detection. A turn now ends as advanced, resumably
interrupted, or blocked. (Historical note: this release used
`TurnEndReason::MaxInnerTurns`; the execution-budget redesign superseded it
with typed `OperationTerminal::Stopped` terminals.) Reaching the inner-turn
limit preserved that historical `MaxInnerTurns` reason and continued with a
structured handoff; cost-budget exhaustion, cancellation, approval, and
verification failure still paused.
Soft-landing reminders ask the model to finish its current atomic step and
update the task plan before the limit is reached.

The durable no-progress watchdog remains a separate safety boundary. It counts
completed mutating tools and structured plan changes as substantive progress,
keeps productive-turn barriers across SQLite recovery, pauses after three
repeated model-fixable gaps, and independently caps eight consecutive
budget-stop interruptions (the historical name was `MaxInnerTurns`).
The continuation envelope carries the objective,
budget state, open gap, task plan, and a bounded assistant checkpoint so a new
session can resume without repeating repository exploration.

Earlier v0.2.50 completed the runtime-owned Goal continuation model.
A per-thread `GoalActor` owns state transitions, run and outer-turn ledgers,
usage, terminal verification, recovery, and SQLite persistence. `RuntimeHost`
owns the composite Goal run, cancellation, and continuation admission. The TUI
submits commands and renders semantic events instead of scheduling turns. Goal
continuation has no fixed turn ceiling: state, cancellation, pending
interactions, workflow ownership, no-progress detection, and token budget are
the stopping boundaries. The persisted continuation counter is telemetry, not
admission policy.

Earlier v0.2.43 scopes the Linux fail-closed default to strict
restricted-read policies. Untrusted folders and strict read-only modes still
refuse to run when neither bubblewrap nor Landlock can enforce them, while
non-strict capability modes keep their established Landlock-plus-seccomp or
plain compatibility fallback when a policy needs bwrap-only features and no
bwrap is on PATH. CI now exercises that fallback path directly.

Current baseline: v0.2.42 adds OS-enforced Linux command isolation and
folder-level trust. Linux uses bubblewrap when available, with Landlock plus
seccomp as the compatible fallback; strict restricted-read policies fail closed
when neither backend can enforce them. Unknown folders load no project-local
configuration, instructions, skills, or named workflows, and start from a
read-only, no-network default without overriding an explicit permission profile
or sandbox policy.

Earlier v0.2.36 gives synchronous single and batch subagents one
runtime-owned invocation lifetime. `RuntimeToolCallRuntime` owns admission,
lifecycle start, child cancellation, worker spawn, join, panic classification,
schema validation, usage, worktree completion, result formatting, and the
exactly-once terminal. Interrupt reaches every admitted child, stops later
admission, waits for cleanup, preserves provider order, and returns the TUI to a
clean next prompt. A child panic becomes an indeterminate tool result plus a
failed subagent terminal instead of escaping RuntimeHost.

