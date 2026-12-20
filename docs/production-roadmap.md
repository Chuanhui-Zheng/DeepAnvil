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

Async delegation remains a durable process task with a separate cancellation
domain. Launch now publishes `task.status.updated` immediately without an
unmatched foreground subagent row. Atomic PID adoption prevents a fast worker's
progress or terminal state from being overwritten, and foreground interrupt
does not stop work that remains explicitly cancellable through `task_stop` and
the TUI task panel. The inline single-child loop, scoped batch runtime, duplicate
formatting, stale adoption path, generic foreground child-executor plumbing,
and source-shape ownership tests are deleted. P1.2c is complete; cross-process
lease, fencing, stale-owner takeover, and task-wide publication remain P1.4.

Earlier v0.2.35 gives each sequential normal tool call one runtime-owned child
lifetime. `RuntimeToolCallRuntime` owns admission, started state, the invocation
cancel token, registered interrupt semantics, the worker, join, panic
classification, permission deltas, and exactly-once terminal. Bounded typed
bridges carry output, permission requests, and MCP elicitation without moving
borrowed TUI or server handlers into the worker. Interrupting bash, an external
tool, or an MCP call waits for process and transport cleanup before the turn
settles or the next prompt starts. P1.2b is complete.

Earlier v0.2.34 moves parallel read-only invocation lifetime into
`RuntimeToolCallRuntime`. Each admitted call has one owner for its concurrency
permit, cancellation view, started state, blocking task, join, panic
classification, and exactly-once terminal. Interrupt reaches calls that have
already started, waits for every worker and transport to clean up, and only
then publishes the RuntimeHost terminal or admits the next prompt. Results are
persisted in provider order even when execution completes out of order.

MCP resource list, template, and read operations accept typed cancellation.
The stdio transport performs a bounded reconnect before returning from a
cancelled request, while SSE closes the request and remains reusable. Direct
CLI and workflow callers without an ambient Tokio runtime use a batch-owned
runtime that is dropped after all workers join. P1.2a is complete.

Earlier v0.2.33 closes the remaining duplicate-write gap in the first P1.1
identity chain. Every submitted hosted prompt has one admission owner and one
durable user item. Foreground and host-adopted
background work share one publication boundary; sequence ranges are reserved
durably before use; selected semantic events are appended before observer or
output visibility; logical turn and conversation-item ids are allocated at
their ownership boundaries; and model replay plus public history reduce the
same canonical completion event. Tool calls and workflows retain their domain
ids, malformed current completions fail closed, and only explicitly legacy
records use isolated compatibility reducers. No current hosted path can append
the same user prompt twice, and no read-time deduplicator hides conflicting
facts. A real DeepSeek gate records, cold-reads, exits, resumes in a second
process, and verifies exact user counts plus complete prior item-object
prefixes and internal/external ids.

Earlier v0.2.30 completes the production TUI migration onto the process-owned
`RuntimeHost`. Foreground turns, DeepSeek stream interruption, interactive
waits, background providers, and saved workflows share the canonical runtime
turn and host-owned cancellation/join boundary. The duplicate TUI
provider/tool/workflow/subagent loops, local operation cancellation owner, and
`TuiTaskSupervisor` are deleted.
Earlier v0.2.29 extends the runtime ownership model into the
process-owned `RuntimeHost` and bounded `ThreadActor` control plane. Typed
operation handles and completion terminals now give headless and TUI turns one
explicit lifecycle boundary. The same release finalizes structured `@` mention
bindings across files, skills, plugins, and MCP resources, recovers rejected
submissions, isolates mention search and input history, and improves TUI
selection, clipboard, status formatting, and submission hints.
Earlier v0.2.28 removes the last production server
`CancelToken::reset()` path. `ActiveTurnManager` now owns one
`turnId -> ActiveTurnEntry` record containing the worker, generation control,
bounded resume mailbox, steer handle, join ownership, and session-permission
metadata. Interrupt permanently cancels the current generation; resume waits
for that generation to return, starts a fresh scope on the same logical turn,
and does not append the original user prompt again. Permission, user-input, and
MCP waiters are cancellation-aware and generation-fenced, stale responses and
steer input are rejected, and replaced generations cannot publish stale
`session.completed` output or runtime/outer cancellation errors. The first
generation keeps its request-id shape; resumed interaction ids carry an internal
generation suffix. CLI arguments, TUI
keys and flows, server/JSONL methods and event names, persistence, and DeepSeek
request behavior remain compatible.

Focused cancellation tests, 778 `deepanvil-runtime` tests, and 107 `server_mode_*`
contracts pass. The full serial workspace gate, workspace Clippy, site build and
SEO, release-helper tests, and the real DeepSeek provider/CLI/history/server,
active turn-control, thread-memory, metadata, list/search, and paginated-read
gates pass. Release workflow `29398197850` passed the complete test, version
check, four-platform build, GitHub Release, npm publish, and npm release-asset
jobs. The public verifier confirmed the GitHub Release,
`@deepanvil-agent/deepanvil@0.2.28`, and `npm exec` installation.

P0.3a introduced a process-owned `RuntimeHost`, one bounded-mailbox
`ThreadActor` per conversation,
an owned and thread-safe `HostedTurnRequest`, and typed `OperationHandle` /
`OperationCompletion` terminals. An actor owns idle `RuntimeThread` state; one
joined operation task owns it while running and returns it before another turn
can start. Explicit interrupt is fenced by `OperationId`, concurrent start is
rejected, handle or event-subscriber loss is not reported as cancellation, and
thread/host shutdown cancels and joins active work. The operation task still
delegates to the existing `RuntimeThread -> ThreadTurnExecutor` path. At that
checkpoint no surface had migrated, so it was not a release point.

P0.3b now moves the persistent event sequence into the thread actor beside
`RuntimeThread`, gives hosted operations a typed turn-versus-headless-session
envelope, and migrates headless execution as the first production
`RuntimeHost` client. The host owns session start/end hooks and events, while a
bounded acknowledged relay preserves the existing borrowed-writer controller
API and reports downstream writer loss as typed execution failure. The
controller's direct thread, event-factory, hook, and session-terminal ownership
and the obsolete source-shape assertion protecting that path are deleted.
Focused host/controller/JSONL tests, the runtime and full serial workspace
gates, Clippy, and real DeepSeek CLI plus history-resume headless smokes pass.
This remains unreleased architecture work: it removes the lifecycle ambiguity
that blocked a safe TUI migration, but it does not yet move the TUI's production
loop onto the host.

P0.3c now makes one actor-owned `OperationId` span every generation of a
logical turn. Each executor attempt has a typed `GenerationFence`, fresh cancel
token, joined task, and generation-aware state snapshot. Interrupt, resume,
steer, and generation validation are serialized through the actor mailbox;
resume coalesces and cannot start until the cancelled generation returns its
thread, event factory, writer, and task lifecycle ownership. The actor creates
the only steer queue, reopens the same task id as Running for a resumed
generation, marks the request as an existing turn so the original user prompt
is not appended again, and publishes one operation terminal after the final
joined generation. Headless sessions remain single-generation and reject
resume. Its mandatory follow-up was to migrate server active turns without
wrapping those old owners around `RuntimeHost`. Seventeen host behavior tests,
780 runtime unit tests, 130 server contracts, 467 TUI tests, the full serial
workspace gate, workspace Clippy, and the complete real DeepSeek release
harness passed at that checkpoint.

P0.3d now migrates production server threads onto one process-owned
`RuntimeHost`. Each `ThreadActor` permanently owns its live `RuntimeThread`;
the server keeps only thread metadata plus a `turnId -> {threadId,
OperationHandle}` routing index. Submit, interrupt, resume, steer, permission,
user-input, and MCP paths use typed actor commands and `GenerationFence`
admission. The actor owns effective per-turn config, persisted task identity,
fresh generation handlers, terminal commit/drop, cancellation, and every join.
`ActiveTurnManager`, the server generation loop, resettable cancellation,
resume mailbox, detached reaper, generation writer, and take/put thread path
are deleted. Server EOF now cancels and joins actor work before returning, and
live metadata and projections remain available while a turn runs.

All 18 host behavior tests, 21 server-runtime contracts, 132 session-server
contracts, 767 runtime unit tests, 12 task-output tests, and 495 TUI tests pass.
The full serial workspace gate and workspace Clippy pass, as does the complete
real DeepSeek provider/CLI/history/server harness, including thread memory,
active-turn resume, controls, metadata, list filters, search, and turn/item
pagination. P0.3d remains unreleased foundation work: the next slice migrates
the TUI onto this proven control plane and deletes its outer operation,
provider-worker, and direct turn-loop ownership before claiming the
user-visible reliability improvement.

P0.3e1 now begins that TUI migration by making the current worker lifetime
explicit before changing session ownership. `TuiAgentRuntime` owns and joins
the agent thread, and a bounded supervisor owns background-current-turn and
auto-memory tasks. Each provider stream now keeps its receiver, cancel token,
and join handle together: foreground turns join after the terminal response,
while backgrounding transfers the complete task to the supervisor. TUI exit
disconnects the bounded event receiver and restores the terminal before it
cancels and joins runtime work. Shutdown closes operation admission before a
non-blocking wake, so a full action mailbox cannot block exit or start a late
turn. Auto-memory uses a cancellable provider path, and `TaskRegistry`
atomically makes a background stop request win over a racing provider success
while preserving incurred usage, including a provider terminal queued before
the completion consumer observes stop. Backgrounding, next-submit, foreground,
approval, goal, history, usage, and budget behavior remain compatible.

P0.3e1 is an unreleased reliability checkpoint, not the completed host
migration. The TUI still owns `OperationCancellation`, mutable
`TuiConversationSession`/`RuntimeThread`, borrowed interaction adapters, and a
surface-specific provider/tool loop. P0.3e2 must introduce the owned typed
interaction broker; later slices move the session and background handoff into
`RuntimeHost` and delete those remaining paths. The existing detached workflow
notification watchers are also still visible debt and must move behind the
host-owned event/task boundary before P0.3e is complete.

P0.3e1 verification passed with core 143/143, runtime 769/769, and TUI 506/506
tests; the serial workspace all-targets gate; workspace Clippy with only
pre-existing warnings; the release real-API smoke; and the full DeepSeek
provider/CLI/history/server control, metadata, search, and pagination harness.

P0.3e2 replaces borrowed TUI interaction handlers with an owned broker and
typed dispatcher. Approval, permission, user-input, and MCP responses are
fenced by operation id, request id, and interaction kind. Interrupt and
shutdown wake every waiter, late responses cannot reach a reused id, and the
bounded ordinary-command mailbox cannot block interaction control or runtime
teardown.

P0.3e3 moves production TUI session ownership into one `RuntimeHost` and one
actor-owned `RuntimeThread`. The UI keeps typed thread and operation handles,
while interrupt and terminal projection follow the addressed `OperationId` and
joined `OperationCompletion`. The local `OperationCancellation`, compatibility
session owner, dual hosted/local controller paths, and source-shape ownership
tests are deleted.

P0.3e4 makes `ThreadTurnExecutor` the only provider/tool/compaction/hook turn
kernel for TUI, server, and headless use. Provider suspension and background
workflow batches have typed outcomes; RuntimeHost admits, cancels, joins, and
settles background providers and workflows. Saved `/workflow` commands submit
typed `HostedWorkflowRequest` values. The old TUI agent runner, provider/tool/
workflow/subagent execution modules, task supervisor, detached workflow
watcher, and their source-shape tests are deleted. Runtime lifecycle operation
ids are also distinct from persisted turn ids and `TaskRegistry` task ids, with
a bounded server regression test covering the ownership boundary.

P0.3e final validation passes runtime-host 39/39, TUI 389/389, runtime 769/769,
the complete serial workspace all-targets gate, workspace Clippy with the
existing non-deny baseline, site and release-helper gates, the real DeepSeek
provider/CLI/history/server harness, and production PTY runs for streamed
output, interruption, next-submit recovery, usage/context projection, and
terminal restoration. P0.3e is now a releasable TUI reliability feature rather
than an unreleased compatibility stage.

P1.1a now removes the provider-background sequence fork left after P0.3e. A
host-adopted provider worker receives a fork of the actor-owned `EventFactory`
allocator, preserving one unique contiguous `(run_id, seq)` stream across the
foreground-to-background handoff without changing the event schema or wire
payloads. The RED handoff test, core event-schema tests, all 40 runtime-host
tests, the serial workspace all-targets gate, and workspace Clippy pass. This
slice deliberately stopped before workflow stream unification.

P1.1b now removes the independent workflow worker and panic-path factories.
Turn-launched workflows, saved workflows, capacity cleanup, shutdown failure,
and the concurrent next foreground turn all consume forks of the parent
thread's allocator. Workflow payload `runId` remains the workflow run id while
the envelope `run_id` consistently identifies the parent thread, preserving
the existing server/TUI payload contract. RED/green lifecycle coverage, all 41
runtime-host tests, the serial workspace all-targets gate, and workspace Clippy
pass. Ordered multi-producer publication, durable semantic journal records,
and replacement of index-derived `turn-N`/`item-N` projection ids remain the
next P1.1 vertical slices.

P1.1c now moves final sequence and timestamp assignment from event construction
into one thread-owned publication boundary. `EventFactory` produces typed
`EventDraft` values; `EventSink::emit` and the observer-only `observe_event`
path consume them while serializing observer, writer, and flush side effects.
An unpublished draft consumes no sequence, while a failed publication consumes
its assigned sequence before cleanup can continue, so no later event can reuse
it. RuntimeHost no longer calls observers directly, its concurrency assertions
verify arrival order without sorting, and the allocation-time event
`AtomicU64` is deleted. Event schema, payloads, JSONL text, server methods, TUI
flows, persistence, cancellation, and shutdown behavior remain compatible.
After rebasing onto the goal continuation redesign, 152 core tests, 43
RuntimeHost tests, 390 TUI tests, the serial workspace all-targets gate, and
workspace Clippy pass. A targeted real DeepSeek CLI and history-replay gate
also passes through the new JSONL publication path, including compatibility
repair without re-executing an incomplete legacy tool call. Durable semantic
journal records and replacement of index-derived `turn-N`/`item-N` projection
ids remain the next P1.1 vertical slices.

P1.1d now makes that thread event identity non-repeating across process
recovery. The publication boundary owns both the next sequence and an optional
typed `EventSequenceStore`; before the first event in each block of 256 it
persists an exclusive `event.sequence.reserved` high-water record under the
same lock that assigns publication order. `SessionTranscript` reduces those
records to their maximum, `RuntimeThread` restores that value only for resume,
and `ThreadActor` obtains its factory through the thread boundary. A crash may
leave a bounded gap, but the same `(run_id, seq)` cannot be reused. Fresh and
legacy histories begin at zero, forks reset because they mint a new thread id,
and rename rewrite plus zstd compression preserve the reservation. Event
schema, envelopes, payloads, CLI/TUI/server flows, and existing history records
remain compatible.

All 156 core tests, 772 runtime tests, 46 RuntimeHost integration tests, 390 TUI
tests, the serial workspace all-targets gate, and workspace Clippy with the
existing warning baseline pass. The real DeepSeek CLI/history-repair gate also
passes. A dedicated two-process smoke emitted `seq=0..47` after reserving
through `256`, then resumed the same thread id at `seq=256..287` after reserving
through `512`. P1.1d remains an unreleased reliability prerequisite. P1.1e can
now persist selected semantic lifecycle and terminal envelopes without using
token deltas as a journal; P1.1f can then replace index-derived
`turn-N`/`item-N` ids with the durable event identity.

P1.1e now makes selected semantic event identity durable before publication.
`EventPublication` remains the only owner of sequence, timestamp, publication
order, and outward visibility; its typed `EventPublicationStore` reserves the
next sequence block and appends a complete `EventEnvelope` under the same lock.
`SessionWriter` is the only durable implementation. A semantic append failure
blocks observer/output delivery and consumes the ambiguous identity, while a
reservation failure consumes nothing. Semantic events are journaled even when
there is no external observer, but transient no-observer drafts remain
unpublished. The sequence-only store is deleted, and no surface-specific or
per-delta journal exists.

The journal is a stable-identity and audit source during this migration, not a
second domain reducer. Conversation messages, task sessions, plan state, usage,
compaction, and completion records retain their existing recovery ownership.
Rewrite, rename, redaction, archive, zstd compression, restoration, fork,
legacy, and malformed-tail behavior preserve that boundary. This eliminates
the crash window where the TUI or server could observe a semantic lifecycle
event without a durable identity, while keeping disk flushes off DeepSeek token
latency.

Focused validation passes with 36 core event tests, all 161 core tests, 775
runtime tests, 48 RuntimeHost integration tests, 390 TUI tests, 14 exec JSONL
contracts, 11 history contracts, 21 server-runtime tests, 132 session-server
tests, and 14 thread-store writer tests. The serial workspace all-targets gate
and workspace Clippy pass with the existing warning baseline. The real
DeepSeek CLI/history-repair gate also passes. An isolated two-process smoke
journaled four exact semantic envelopes at `seq=0..56`, then resumed the same
thread id and journaled four at `seq=256..300`; reservations advanced from
`256` to `512`, while 51 first-process and 39 resumed-process stream deltas
produced no journal records.

P1.1f now replaces position-derived public history identity with typed logical
turn and conversation-item ownership. `HostedTurnRequest` allocates one
`TurnId` before actor admission and retains it across resumed generations;
`SessionWriter` clones share one ordered record ledger but keep independent
turn scopes, updating the ledger only after the JSONL append succeeds. New
`conversation.message` records persist both `id` and `turn_id`, and
`SessionTranscript` exposes identified records as the single projection source
while retaining messages as a derived model-replay view.

`ThreadStore` groups identified records by their persisted turn id. Ordinary
messages use their persisted item id; tool calls keep the DeepSeek call id,
file changes add the existing `:file-change` suffix, workflows keep their run
id, and tool results update the request item instead of minting another public
wrapper. Malformed partial identity fails closed. One named legacy projector
keeps old histories readable, but no current writer, RuntimeHost path, or
server route can mint `turn-N` / `item-N` identity.

Focused core, RuntimeHost, server-runtime, ThreadStore, persistence, TUI, and
compatibility tests pass, followed by the serial workspace all-targets gate and
workspace Clippy with the existing warning baseline. The real DeepSeek release
harness records and cold-reads one turn, starts a second `deepanvil exec` process,
resumes the same thread, recalls the first-process sentinel, and proves that the
old turn/item id prefix is unchanged while the resumed turn receives new typed
ids. P1.1f is complete and released in v0.2.31.

P1.1g now makes completed model output canonical across live and cold paths.
`ModelResponseIdentity` reserves agent-message, reasoning, and proposed-plan
ids before the first provider delta and travels with the response through
suspension, host adoption, persisted approval state, and continuation. After
runtime validation, one typed `CompletedModelResponse` is published and
persisted as `model.response.completed`; new assistant responses are no longer
double-written as `conversation.message` records.

`SessionWriter`, `SessionTranscript`, `JsonlThreadStore`, and
`RuntimeEventProjector` reduce that same fact. Live `item_started`, delta, and
`item_completed` events use the ids that cold `thread/turns/list` and
`thread/items/list` return after restart. The projector no longer owns static
text ids, completed-text accumulation, or terminal completion synthesis. The
combined assistant projection remains only in the named legacy-record branch,
and malformed canonical events cannot fall back to it.

Focused core, runtime, RuntimeHost, TUI, session-server, server-runtime,
ThreadStore, JSONL, and history tests pass, followed by the serial workspace
all-targets gate and workspace Clippy with the existing warning baseline. The
real DeepSeek release gate verifies CLI output, legacy repair without tool
re-execution, cross-process record/reload/resume, complete canonical item-object
prefixes, matching internal/external ids, server thread memory, active-turn
resume, and paginated turn/item projections. P1.1g is complete and released in
v0.2.32.

P1.1h now makes user-turn admission canonical. `ThreadTurnContext::prepare`
remains the sole hosted owner: it binds the logical turn, appends one identified
`conversation.message` record, and only then commits the prompt to the model
conversation. A failed durable append therefore prevents an unrecorded prompt
from reaching DeepSeek or the public projection ledger.

`AgentConversationContext` is now an explicit `Owned` / `Borrowed` provenance
boundary. Owned child-agent bootstrap creates independent model context and has
no session writer. Borrowed bootstrap uses the runtime session's conversation
and writer for later tool and completed-model records, but never bootstraps the
already-admitted user prompt. The obsolete initial-history helper and its
source-shape ownership tests are deleted; no read-time duplicate filter or
compatibility branch replaces them.

Focused runtime, RuntimeHost, server, ThreadStore, real-harness, and persistence
tests prove one user item per logical turn, transactional admission failure,
and matching live/cold identities. The serial workspace all-targets gate,
workspace Clippy with the existing warning baseline, site and release-helper
gates, and the real DeepSeek cross-process server harness pass. Existing
duplicate histories remain readable without mutation. P1.1h is complete and
released in v0.2.33.

P1.2a now gives parallel read-only tool calls one runtime-owned lifecycle.
`RuntimeToolCallRuntime` owns admission permits, cancellation observation,
execution-start state, blocking workers, joins, panic classification, and the
exactly-once terminal for every invocation. RuntimeHost interrupt therefore
reaches already-started calls and waits for all cleanup before publishing the
operation terminal or admitting the next turn. Natural completion wins a
cancellation race, a panic after dispatch is indeterminate, and batch results
retain provider request order even when workers finish out of order.

MCP resource list, template, and read paths now carry typed cancellation through
the registry, client, and transport. Cancelled stdio requests perform a bounded
reconnect before returning, while SSE requests close and leave the transport
reusable. Direct CLI and workflow child-agent paths without an ambient Tokio
runtime create a batch-owned runtime whose lifetime ends only after every
worker joins. The `deepanvil-tools` scoped-thread batch helpers, their pre-spawn-only
cancellation test, the top-level shim export, and source-shape ownership tests
are deleted.

Runtime, RuntimeHost, MCP, tools, workflow, and TUI behavior tests pass, followed
by the serial workspace all-targets gate, workspace Clippy with the established
warning baseline, site and release-helper gates, and the full real DeepSeek
provider/CLI/history/server harness. CLI arguments, TUI flows, server/JSONL,
persistence, and provider request ordering remain compatible. P1.2a is complete
and released in v0.2.34; normal tools and subagents remain P1.2b and P1.2c.

P1.2b now gives every sequential normal tool call one runtime-owned child
lifetime. `RuntimeToolCallRuntime` owns pre-start admission, the started marker,
registered `CooperativeCancel` or `WaitForTerminal` behavior, a child cancel
token, the blocking worker, join, panic classification, and exactly-once
terminal selection. Output chunks, permission requests, and MCP elicitation use
bounded typed bridges; permission changes return as a typed overlay delta and
merge into canonical turn state before later sibling calls.

Interrupting bash, external tools, or MCP calls now waits for process,
managed-proxy, and transport cleanup before the RuntimeHost terminal is
published or another turn starts. `WaitForTerminal` keeps the observed result,
natural completion wins a cancellation race, a panic after start is
indeterminate, and output publication failure cannot detach the invocation or
replace an already observed tool result. Parent callback panics are isolated so
worker ownership remains joined during unwind.

The borrowed normal execution context, fallback executor owner, direct inline
router path, and associated source-shape tests are deleted. Runtime-special
tools, workflows, and subagents retain their explicit owners rather than being
wrapped in a second scheduler. Sixteen normal-runtime ownership tests, all 794
runtime library tests, 59 lifecycle contracts, four server interrupt
regressions, the serial workspace gate, workspace Clippy, site and release
helpers, and the complete real DeepSeek provider/CLI/history/server harness
pass. CLI arguments, TUI flows, server/JSONL, persistence, tool identities, and
permission payloads remain compatible. P1.2b is complete and released in
v0.2.35.

P1.2c now gives synchronous single and batch subagents one runtime-owned
invocation lifetime. `RuntimeToolCallRuntime` owns admission, lifecycle start,
the invocation-scoped child cancel token, worker spawn, join, panic
classification, schema validation, usage, worktree completion, provider-order
result folding, and exactly-once terminal selection. Interrupt reaches all
admitted children, prevents later admission, waits for every worker and
worktree owner to finish, and returns RuntimeHost to a clean next prompt. A
child panic after admission becomes one indeterminate tool result and one
failed subagent lifecycle terminal without escaping the host; clean worktree
isolation is still removed after the panic.

Async delegation remains an independently cancellable durable process task.
Launch emits the existing typed `task.status.updated` event for immediate TUI
projection and no longer emits an unmatched foreground `subagent.started`.
`TaskRegistry` atomically adopts the real PID, Running state, and start time
before the worker may persist progress or terminal state. Late adoption cannot
overwrite a terminal task, the parent reaper reloads cross-process completion,
and foreground interrupt does not stop a registered async worker; `task_stop`
and the TUI task panel remain the explicit cancellation owners.

The inline single-child loop, `thread::scope` batch runtime, duplicate
schema/worktree/result formatting, stale parent adoption path, obsolete generic
foreground child-executor plumbing, and source-shape ownership tests are
deleted. All 800 runtime library tests, 50 RuntimeHost integration tests, 12
JSONL subagent contracts, focused TUI projections, the serial workspace gate,
workspace Clippy with the established warning baseline, site and release helper
gates, and the complete real DeepSeek release harness pass. A dedicated real
DeepSeek subagent smoke returns successful child and parent sentinels with
paired lifecycle events and a successful session terminal. CLI, TUI,
server/JSONL, persisted task fields, tool schemas, synchronous subagent payloads,
provider order, and DeepSeek request behavior remain compatible. P1.2c is
complete and released in v0.2.36; cross-process live publication, lease,
fencing, and stale-owner takeover remain P1.4.

Earlier v0.2.26 replaces the TUI's unbounded runtime-event and
user-action lanes with blocking bounded mailboxes of 256 and 64 values. Slow or
paused rendering now applies producer backpressure without silently dropping
assistant output, approval, error, or terminal events. Runtime compaction and
approved background continuation project the original typed `EventEnvelope`
through `EventObserver`; the TUI-local JSONL writer, partial-frame buffer, and
deserialize/recreate envelope path are deleted. Provider streaming, mention
catalog refresh, and silent child-agent event disposal also have explicit
bounded admission, and the silent drain worker is joined before return. CLI,
TUI interactions, server/JSONL, persistence, and DeepSeek behavior remain
compatible. The release passed focused observer/mailbox/compaction, complete
serial workspace, Clippy, site, release-script, and real DeepSeek provider
gates. Release workflow `29388934712` passed the complete test, four-platform
build, GitHub Release, npm publish, and npm release-asset jobs; the public
verifier confirmed the GitHub Release, `@deepanvil-agent/deepanvil@0.2.26`, and `npm exec`
installation.

Earlier v0.2.25 gives the managed network proxy one explicit
supervisor owner. It admits at most 32 concurrent connections, bounds request
and header framing before parsing, sends permission-block reports through a
fixed-capacity channel, resolves and connects with deadlines, and keeps every
connection in one cancellable `JoinSet`. Dropping a TUI bash, runtime bash, or
server `command/exec` proxy stops admission, aborts and awaits all active
connections, closes CONNECT tunnel endpoints, and joins the supervisor thread.
CLI, TUI, permission-profile, proxy environment, server/JSONL, and persistence
contracts remain unchanged; overload and framing violations now receive
bounded HTTP diagnostics. The release passed the complete serial workspace,
Clippy, site, release-script, and real DeepSeek provider gates. Release workflow
`29385203632` then passed the complete test, four-platform build, GitHub
Release, npm publish, and npm release-asset graph; the public verifier confirmed
the GitHub Release, `@deepanvil-agent/deepanvil@0.2.25`, and `npm exec` installation.

Earlier v0.2.24 closes every accepted tool call with one truthful terminal,
repairs incomplete historical calls without replay, bounds process output and
tool-facing file admission, and gives ordinary tools, MCP servers, workflows,
async subagents, verifier commands, and server shells an explicit cleanup or
reaper owner. Recovered workers are identity-checked before signaling, server
shutdown is bounded and two-phase, and internal worker API keys use a bounded
anonymous stdin pipe instead of argv or workflow records. Known follow-up areas
include Windows descendant-tree parity, a total WorkflowHost deadline, and
runtime-owned file-input admission.

Earlier v0.2.23 gives the TUI native-feeling mouse text
interaction. Left-drag selects transcript text with a theme-aware,
foreground-preserving highlight; release copies through OSC 52 (plus
`pbcopy` on macOS) with a transient status-line notice. Selections anchor in
content space so streaming and scrolling never shift them; extraction
restores whitespace dropped at soft wraps while keeping hard-split words
unbroken, and counts display width for CJK. Double-click selects and copies
the word under the cursor, dragging onto the first/last transcript row keeps
auto-scrolling from the animation tick while the pointer sits still, and a
floating `Jump to bottom` pill re-arms auto-follow on click.

Earlier v0.2.22 replaces the synchronous TUI-only `@file` index with
an owned streaming `deepanvil-file-search` subsystem. It supports canonical
multi-root browse/fuzzy search, exclude and Git-ignore controls, million-path
bounded latency/memory gates, Codex-compatible app-server `fuzzyFileSearch/*`
sessions, and thread-bound `mention/search/*` sessions. Files, Skills,
Plugins, MCP Resources, and Resource Templates now share typed candidates and
stable target identities. TUI and app-server submissions carry atomic
bindings, rebase them across preceding edits, invalidate them on overlapping
edits, and revalidate/expand the exact selected target through the active
workspace and MCP registry. Legacy `@file` and `$skill` input remains
compatible.

Earlier v0.2.21 gives a DeepSeek turn that ends without visible content or a
tool call one bounded semantic recovery request. A request-local
instruction changes the retry without mutating conversation history, preserves
the preceding valid tool-call/tool-result boundary, and keeps reasoning-only
responses invalid. Streaming recovery suppresses reasoning already shown by the
failed attempt while continuing to emit recovered content and tool progress.
Reported usage from both attempts is combined. Foreground and detached TUI turns
no longer lose usage reported by the failed recovery attempt, while controller
paths retain their runtime-owned accounting. Foreground TUI provider requests
use serialized admission while the historical `max_budget_usd` config was
active (superseded by the `[budget]` execution-budget redesign), and later
turns failed preflight before their prompt entered conversation history once
completed usage was over budget. Synchronous child-agent usage is emitted and persisted
immediately; budget mode disables parallel batches and rejects asynchronous
children so their usage is reconciled before the parent turn proceeds. Each
synchronous child receives only the aggregate budget remaining in its parent,
and crossing that limit prevents later children in the same provider turn.
Detached provider completions remain task-scoped: priced usage and redacted
errors are persisted as `background_task.provider_response`, without writing a
global `session.completed` record. A `session.usage_baseline` starts a new
accounting epoch on resume, preserving earlier foreground snapshots and
detached deltas without loss or double counting.
Foreground and background TUI failures and controller-backed CLI/server turns
keep the real diagnostic in task and session state; optional
`session.completed.error`, detached `background_task.provider_response`, and
persisted task errors use the existing secret redactor before disk writes.
Goal usage now counts input plus output tokens rather than adding cache hits a
second time. Detached completions and approved continuations apply exact usage
deltas, while synchronized Goal-store mutations prevent concurrent updates from
overwriting each other. Historical cache-inflated Goal values are not migrated
automatically.
Earlier v0.2.20 makes the TUI
resilient to long interactive content: large pastes remain compact before and
after submission, Goal and plan surfaces truncate by display width, approval
decisions stay visible, candidate menus follow selection, tool headers preserve
status, and the footer degrades by information priority with permission-mode
semantic colors. Earlier v0.2.19 lets process managers inside the macOS workspace-write
and read-only Seatbelt profiles signal their own child workers. This restores
Vitest, Tinypool, Jest, and similar worker-pool cleanup after failures and
shutdown without granting authority over unrelated or same-sandbox processes.
The regression suite exercises real child termination in both profiles and
keeps the broader signal targets denied. Earlier v0.2.18 preserves unknown
DeepSeek function calls instead of turning them into terminal provider errors.
Each call keeps its provider id,
function name, and raw arguments. Configured external names remain
`ToolName::External` with their declared action, unresolved `mcp__*` names
remain `ToolName::Mcp`, and other generic unresolved names become
`ToolName::External`. Every unresolved request receives provisional
`ActionKind::Read` and fails registry validation before approval, hooks, task
creation, or execution. DeepAnvil records the matching failed tool result and
returns it to DeepSeek for correction inside the same agent turn;
command-shaped names are never inferred or executed as `bash`. Streaming and
non-streaming responses use the same preservation boundary. Earlier v0.2.17
keeps the active Goal activity timer
cumulative across automatic continuations by rendering persisted
completed-turn time plus the current-turn delta. Between-turn, paused,
terminal-status, and offline time remains excluded. `/goal resume` preserves
the objective, token budget, token usage, elapsed time, and original creation
timestamp instead of replacing the Goal record. Same-session reactivation and
cross-session migration use one persisted store replacement; cross-session
migration pauses the source, refuses to overwrite an occupied target, and
leaves both persisted and live TUI state unchanged on failure. Restored history
projects the preserved Goal state before `TurnStarted`, so the first running
frame includes its elapsed-time base. This remains a TUI-owned continuation
path; the runtime Goal orchestrator, durable cursor, lease, and fencing work are
still open. Earlier v0.2.16 makes context compaction visible through its full
TUI lifecycle. Automatic soft-limit, hard-limit, and
prompt-too-long recovery emit typed `context.compaction.started` before budget
hooks, compaction hooks, or remote summary work can block. Manual `/compact`
also enters the existing `Compacting context...` state before its synchronous
summary call. Ctrl+C, Esc, and Ctrl+G remain live in that state and now cancel
hooks plus the underlying streaming DeepSeek HTTP operation. Waiting for
response headers, retry waits, error bodies, and SSE reads now race
cancellation through async reqwest with operation-scoped Hickory-DNS clients.
The temporary synchronous provider facade uses one joined worker and an
acknowledged zero-capacity step handoff, so callback cancellation cannot leave
prefetched or same-frame deltas, or detached transport work, behind. Malformed
or prematurely ended SSE streams fail explicitly and retry only before any
visible step; a known tool with malformed JSON arguments is preserved as a
tool request, then validated before approval, hooks, task creation, or
execution so DeepAnvil can return a corrective tool failure. Successful compaction
is projected only after summary persistence and the post-compact hook finish,
while retaining the detailed reason, strategy, and collapsed-message notice.
Earlier v0.2.15 makes DeepSeek history replay
reject incomplete assistant turns. TUI resume removes legacy assistant turns
that contain reasoning but no visible content or tool calls before the next
provider request, and new reasoning-only responses are retried instead of
being persisted. Valid reasoning attached to tool calls remains available for
DeepSeek replay. The real API release gate now seeds malformed history and
verifies that the resumed turn completes successfully.
Earlier v0.2.14 gives server-mode clients MCP
elicitation parity with the TUI path. Stdio MCP `elicitation/create` requests
now emit `mcp_elicitation_request`, clients respond with
`mcp_elicitation/respond` by stable runtime `requestId`, and the original MCP
tool call continues after DeepAnvil writes accept/decline back to the MCP server.
The same baseline also keeps server `command/exec` ownership intact when
clients inspect shells: `shell/list` no longer reaps or lists command/exec-owned
backing shell sessions, so `command_exec_completed` remains on the command/exec
task-control path.
Earlier v0.2.13 routes runtime task output through a bounded, UTF-8-safe
task-output store. Long-running TUI bash and server `command/exec` sessions no
longer retain unbounded per-process stdout/stderr buffers, streaming
command/exec deltas survive retained-output rebasing without resetting
cumulative output caps, and completed, stopped, or permission-denied processes
evict retained output when the runtime observes the terminal path. Earlier
v0.2.12 overhauls TUI scroll performance so long sessions stay
responsive. A new frame scheduler coalesces wheel events and caps per-batch
event processing, message rendering flows through a message-version-based cache
instead of redrawing the full transcript every frame, and a virtual viewport
renders only the visible messages. Scroll metrics widen to `usize` so sessions
longer than 65,535 lines scroll correctly, and the bottom status line drops the
`scroll: N/total` indicator. Earlier v0.2.11 routes
TUI keyboard handling
through a context-aware shortcut resolver. Global, composer, running-turn, and
approval-dialog shortcuts keep their existing behavior, but the resolver,
focused tests, and shortcut help rendering now share one binding boundary so
future keymap, permission-dialog, and task-control changes can be verified
without scattering more state-specific key checks. Earlier v0.2.10 makes TUI
compacted-context notices explain the runtime compaction reason and strategy.
Runtime `context.compacted` events now project their reason, strategy,
collapsed-message count, and status text into the TUI so long DeepSeek sessions
can distinguish near-limit compaction, hard-limit compaction, and
prompt-too-long recovery instead of showing only a generic before/after message
total. Earlier v0.2.9 makes TUI main-agent automatic compaction and
prompt-too-long retry recovery runtime-owned. The TUI main loop now asks
`deepanvil-runtime` to run pre-turn compaction and classify provider context-length
errors, while runtime `context.compacted` events still project into the TUI
compacted-context notice and context meter. This keeps the most visible
long-session recovery path aligned with server and child-agent compaction policy
instead of leaving retry state in the renderer loop. Earlier v0.2.8 moves
command/exec sandbox-policy mapping, active permission-profile
inheritance, filesystem root/glob materialization, network domain policy, and
Unix socket allowlist resolution behind a focused `server/command_exec_sandbox`
boundary. TUI bash and server `command/exec` still share the same sandbox
behavior and JSON wire shapes, but future permission, network, filesystem, and
task-control work can test that boundary without threading more policy logic
through the large server loop. Earlier v0.2.7 moves the reusable user,
persisted, assistant-message,
proposed-plan, and reasoning thread-item projection types into `deepanvil-core`.
Runtime projection still emits the same server/TUI JSON, but live TUI streams,
active steer user messages, and resumed history/read/list views now pass
through one typed item boundary before serialization, reducing drift between
the transcript cards users see in fresh and resumed sessions. Earlier v0.2.6 made DeepSeek proposed-plan streams
visible in the TUI as a dedicated scrollback message instead of leaking
`<proposed_plan>` tags into ordinary assistant text. The server projection and
TUI share the same UTF-8-safe proposed-plan stream parser, so split tags,
incomplete plan tags, and Chinese streaming text keep one tested behavior
across local and server-facing transcript surfaces. Earlier v0.2.5 made server
`command/exec` network-deny handling use the same runtime permission evaluation
boundary as TUI bash. Requestable command/exec network blocks still produce the
existing permission request and retry flow, while configured denylist blocks
now surface an explicit policy-denial error instead of falling through as an
unpromptable missing request. Earlier v0.2.4 made TUI bash network-deny
handling use that runtime permission evaluation path, so denylisted network
blocks produce an explicit policy denial instead of disappearing as a
non-promptable `Option::None` case. Earlier v0.2.3 routed stdio MCP
`elicitation/create`
requests through the TUI pending-interaction path. The
post-v0.2.3 P0 refactor line now has several narrow slices: the runtime tool
scheduler makes `runtime_tool_scheduler` own normal, readonly batch, and
sync-subagent batch selection rules so mixed tool batches stop at
non-concurrent boundaries, and the text item projection slice moves
agent-message, plan, and reasoning item lifecycle state into
`tool_item_projection` so TUI/server streams share one tested start/delta/finish
shape for the most visible transcript items. The follow-on typed text item slice
keeps those same wire shapes but constructs agent-message, plan, and reasoning
items through a focused typed projection enum first, giving the later
Codex-style `ThreadItem` protocol migration a narrow tested entry point. The
same typed-protocol path now covers command execution plus MCP, dynamic
tool-call, file-change, and workflow transcript items too, so TUI command,
external-tool, edit/file-change, and workflow cards keep their existing wire
shapes while moving toward typed construction before shell streaming,
tool-error diagnostics, and task-control behavior evolve further. Those typed
transcript projections now also share a thin `ProjectedThreadItem` serialization
exit, matching Codex's enum-shaped item boundary without changing the current
server/TUI JSON contract. Realtime command, MCP, and dynamic tool-call
lifecycle state now also lives behind `ProjectedToolCallItem`, so the runtime
event projector stores typed projection state instead of ad hoc tool item
fields while preserving the same TUI card payloads. Realtime `fileChange`
lifecycle state now follows the same pattern through `ProjectedFileChangeItem`,
keeping edit/write cards typed before the projector emits the unchanged
server/TUI payload. Workflow lifecycle aggregation now also lives behind
`ProjectedWorkflowItem`, so run/task/result state is typed before the projector
emits the unchanged workflow card payload. Server active-steer user-message
item payloads now also use the shared `ProjectedThreadItem` path instead of
processor-local JSON, keeping TUI-visible steer cards aligned with the same
typed projection boundary. Persisted thread-store system, user, assistant, and
tool message projections now also enter that shared typed projection path
before serializing the unchanged history/read/list JSON, reducing drift between
live TUI transcript cards and resumed thread views. A server can now ask for
URL/form input during an MCP tool call, the TUI projects that request as a
visible waiting-input prompt keyed by the runtime interaction id, and DeepAnvil
writes the accept/decline response back before continuing the original tool
call. Earlier v0.2.2 hardened
DeepSeek tool-call compatibility:
`update_goal` and `update_plan` normalize the status aliases and boolean status
flags DeepSeek emits before validation, the `glob`/`update_goal` JSON Schemas
gain nullable/`anyOf` support, tool validation errors now list the allowed and
required properties, and the system prompt stops inlining full tool schemas in
favor of concise usage examples. The same line adds reasoning-content replay, a
tool-count upper bound, and an empty-response retry for DeepSeek turns, a
stale-plan freshness reminder, and a changelog-page SEO check that validates the
React source instead of rendered HTML.
Earlier v0.2.1 continued the Codex/package 3
processor pass: `permission/respond` and `user_input/respond` now resolve their
pending request ids inside focused server processors instead of the generic
`server.rs` module. This keeps server-mode interactive responses aligned with
Codex's request-processor ownership and package 3's request-id-driven pending
permission flow, without changing wire event names or response semantics.
Earlier v0.2.0 started the feature-release line with a TUI-visible permission
approval improvement: runtime pending interaction records now preserve the
permission request kind for network blocks, filesystem write grants, and
unsandboxed shell retries, and the TUI approval modal uses that kind to show a
risk-specific title instead of a generic approval title. The same v0.2.0 line
also fixes the `request_permissions` runtime path so the tool bypasses the
normal tool approval gate and reaches the runtime permission handler, letting
TUI/server users approve session-scoped directory and network grants through the
intended pending-permission flow.
Earlier v0.1.191 and the follow-on TUI bridge slice own
approved background provider-response continuation execution in `deepanvil-runtime`:
the runtime consumes the pending provider response from `TaskRegistry` and
derives the single preapproved tool-call id before the TUI resumes a
backgrounded turn. Runtime provider-cycle, turn-loop, and agent-loop inputs
carry a typed `RuntimeTurnContinuation` instead of a bare
`ProviderResponse`; the provider cycle consumes the continuation once, seeds the
turn permission overlay with the preapproved tool-call id, and the approval gate
consumes that id exactly once for the matching tool call. The TUI bridge now
converts approved background continuations into runtime `ThreadTurnRequest`
continuations and projects runtime JSONL events back into TUI events, retiring
the renderer-owned preapproved provider/tool loop. The follow-on TUI
notification slice now preserves workflow terminal notification ids across the
pending queue, action channel, and turn-result continuation boundary instead of
recasting queued workflow continuations as plain user prompts. The TUI agent
loop now also routes submitted turns through a named source boundary: human
submits still get user-authored `@file` mention expansion, while workflow
notification continuations are forwarded as typed follow-ups without user
prompt preprocessing; the same source boundary now also supplies the TUI task
label, so workflow follow-up turns show a stable notification label instead of
raw notification payload text, uses that label as the session title seed when a
workflow follow-up creates the first recorded history thread, and records
workflow follow-ups as non-backtrackable context so the TUI backtrack command
still targets the user's last real submit. The TUI goal-turn loop now also
receives that submitted-turn boundary directly, so task-label and backtrack
presentation metadata stay grouped with the submitted turn instead of crossing
the loop as parallel ad hoc fields. Earlier v0.1.191 makes
`RuntimeProviderResponseStep` consume the
named `RuntimeProviderResponseInput` directly and carries child-agent executors
