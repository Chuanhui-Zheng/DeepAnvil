#!/usr/bin/env node

import { createHash } from "node:crypto";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const DEFAULT_MANIFEST =
  "docs/superpowers/specs/2026-07-21-runtime-owned-typed-surface-private-contract.manifest.json";
const DEFAULT_DIGEST =
  "docs/superpowers/specs/2026-07-21-runtime-owned-typed-surface-private-contract.digest.json";
const REVIEWED_ARTIFACT_PATHS = [
  "docs/superpowers/specs/2026-07-21-runtime-owned-typed-surface-private-contract.md",
  DEFAULT_MANIFEST,
  "docs/superpowers/plans/2026-07-21-runtime-owned-typed-surface-implementation.md",
];
const RUNTIME_SURFACE_MODULES = [
  "commands",
  "commit",
  "host",
  "hub",
  "identity",
  "ingress",
  "interaction",
  "operation",
  "projection",
  "reducer",
  "store",
];
const UNSTABLE_SURFACE_SOURCE_ROOTS = [
  "crates/deepanvil-runtime/src",
  "crates/deepanvil-runtime/tests",
  "crates/deepanvil-tui/src",
];
const LEGACY_INTERACTION_SYMBOLS = [
  "RuntimePendingInteractionStore",
  "RuntimePendingInteractionRecord",
  "with_pending_interactions",
];
const LEGACY_INTERACTION_SOURCE_ROOTS = ["crates"];
const GENERATED_SOURCE_DIRECTORY_NAMES = new Set(["target", "generated", ".generated"]);

// Inventory validation revisits the same Rust sources for each closed-world
// mutation fixture. Keep the lexical mask reusable while preserving distinct
// entries for synthetic source overrides used by the self-tests.
const rustNonCodeMaskCache = new Map();
const cfgTestMaskCache = new Map();
const repoFileListCache = new Map();
const repoSourceDiskCache = new Map();
const tuiOwnerImportsCache = new Map();
const unstableSurfaceRefsCache = new Map();
const legacyInteractionCache = new Map();
const cfgTestExternalModsCache = new Map();
const tuiMutationFileCache = new Map();
const rustCommentStripCache = new Map();
const rustEnumParseCache = new Map();
const sourceLinesCache = new Map();
const fullRepoScanCache = new Map();

function sourceLines(source) {
  let cached = sourceLinesCache.get(source);
  if (cached === undefined) {
    cached = source.split(/\r?\n/);
    sourceLinesCache.set(source, cached);
  }
  return cached;
}

function memoByFileContent(cache, key, rawSource, compute) {
  const cached = cache.get(key);
  if (cached && cached.rawSource === rawSource) return cached.value;
  const value = compute();
  cache.set(key, { rawSource, value });
  return value;
}

const TABLES = {
  source_fact_columns: "source_facts",
  non_event_source_columns: "non_event_sources",
  thread_command_columns: "thread_commands",
  host_command_columns: "host_commands",
  tui_action_columns: "tui_actions",
  tui_entrypoint_columns: "tui_entrypoints",
  acp_projection_columns: "acp_projection_matrix",
  acp_terminal_mapping_columns: "acp_terminal_mapping",
  acp_pre_reservation_prompt_failure_columns: "acp_pre_reservation_prompt_failure_matrix",
  jsonl_request_columns: "jsonl_request_inventory",
  jsonl_event_columns: "jsonl_event_inventory",
  budget_source_columns: "budget_sources",
  bootstrap_credential_command_columns: "bootstrap_credential_commands",
  cancel_operation_source_state_columns: "cancel_operation_source_state_matrix",
  deferred_state_repair_columns: "deferred_state_repair_matrix",
  acp_family_disposition_columns: "acp_family_dispositions",
  acp_capability_call_columns: "acp_capability_call_inventory",
  acp_prompt_binding_transition_columns: "acp_prompt_binding_transitions",
  acp_capability_settlement_columns: "acp_capability_settlement_matrix",
  operation_transition_columns: "operation_transitions",
  generation_transition_columns: "generation_transitions",
  operation_terminal_mapping_columns: "operation_terminal_mapping",
  history_status_columns: "history_statuses",
  history_item_columns: "history_items",
  interaction_unavailable_settlement_source_columns:
    "interaction_unavailable_settlement_source_matrix",
  post_materialization_recovery_columns: "post_materialization_recovery_matrix",
  goal_continuation_stop_mapping_columns: "goal_continuation_stop_mapping",
  task_status_transition_columns: "task_status_transitions",
  workflow_run_status_transition_columns: "workflow_run_status_transitions",
  workflow_phase_status_transition_columns: "workflow_phase_status_transitions",
  workflow_agent_attempt_transition_columns: "workflow_agent_attempt_transitions",
  subagent_status_transition_columns: "subagent_status_transitions",
  jsonl_supervisor_transition_columns: "jsonl_supervisor_transitions",
  jsonl_supervisor_close_matrix_columns: "jsonl_supervisor_close_matrix",
  jsonl_routing_matrix_columns: "jsonl_routing_matrix",
  jsonl_permission_publication_transition_columns:
    "jsonl_permission_publication_transitions",
  jsonl_opaque_permission_entry_transition_columns:
    "jsonl_opaque_permission_entry_transitions",
  jsonl_direct_interaction_entry_transition_columns:
    "jsonl_direct_interaction_entry_transitions",
};

const ID_TABLES = new Set([
  "source_facts",
  "non_event_sources",
  "thread_commands",
  "host_commands",
  "tui_actions",
  "tui_entrypoints",
  "acp_projection_matrix",
  "acp_terminal_mapping",
  "acp_pre_reservation_prompt_failure_matrix",
  "jsonl_request_inventory",
  "jsonl_event_inventory",
  "budget_sources",
  "bootstrap_credential_commands",
  "cancel_operation_source_state_matrix",
  "deferred_state_repair_matrix",
  "acp_family_dispositions",
  "acp_capability_call_inventory",
  "acp_capability_settlement_matrix",
  "history_statuses",
  "history_items",
  "interaction_unavailable_settlement_source_matrix",
  "goal_continuation_stop_mapping",
  "jsonl_supervisor_transitions",
  "jsonl_supervisor_close_matrix",
  "jsonl_routing_matrix",
  "jsonl_permission_publication_transitions",
]);

const TERMINAL_TRANSITION_STATES = {
  task_status_transitions: ["Stopped", "Completed", "Failed", "Blocked", "Cancelled"],
  workflow_run_status_transitions: ["Stopped", "Completed", "Failed", "Cancelled"],
  workflow_phase_status_transitions: ["Stopped", "Completed", "Failed", "Cancelled"],
  workflow_agent_attempt_transitions: ["Cached", "Completed", "Failed", "Cancelled"],
  subagent_status_transitions: ["Completed", "Failed", "Blocked", "Cancelled"],
};

const COMMAND_CAPABILITIES = new Set([
  "ControlAnyVisibleOperation",
  "ControlBoundOperation",
  "LegacyCancelCurrent",
  "LegacyInterruptResume",
  "LegacyJsonlControl",
  "ManageFolderTrust",
  "ManageGoal",
  "ManageHostSettings",
  "ManageMemory",
  "ManageMemoryWhenMemoryBacked",
  "ManagePinnedContext",
  "ManagePinnedContextWhenPinToThread",
  "ManagePinnedContextWhenTokenHasPin",
  "ManageSessionCatalog",
  "ManageSessionLifecycle",
  "ManageTask",
  "ManageWorkflow",
  "MatchingHostDomainCapability",
  "ReadCatalog",
  "ReadHostPolicy",
  "ReadHostSettings",
  "ReadSessionCatalog",
  "RepairThread",
  "RespondGrantedInteraction",
  "ShutdownHost",
  "SubmitOperation",
]);

const COMMAND_ERRORS = new Set([
  "AdmissionClosed",
  "CapabilityDenied",
  "CapacityExceeded",
  "HostShuttingDown",
  "IllegalState",
  "InvalidContent",
  "InvalidCursor",
  "InvalidInput",
  "InvalidRequest",
  "NotFound",
  "OperationActive",
  "OperationAlreadyTerminal",
  "OperationNotInterrupted",
  "OperationNotSteerable",
  "RuntimeUnavailable",
  "StaleFence",
  "StaleLease",
  "StaleResponseRoute",
  "StaleRevision",
  "StoreUnavailable",
  "ThreadClosed",
  "ThreadOwnedElsewhere",
  "UnknownGeneration",
  "UnknownGoal",
  "UnknownInteraction",
  "UnknownOperation",
  "UnknownSession",
  "UnknownTask",
  "UnknownWorkflow",
  "UnsupportedContent",
  "WrongAttachment",
  "WrongAuthorityFingerprint",
  "WrongHost",
  "WrongInteractionKind",
  "WrongOwnerEpoch",
  "WrongResponseToken",
  "WrongThread",
]);

const COMMAND_FENCES = new Set([
  "CatalogRevision",
  "DurableRevision",
  "GoalCatalogRevision",
  "HostIncarnation",
  "InteractionRevision",
  "MemoryRevision",
  "OptionalSurfaceOperationFenceAfterResolution",
  "PinnedContextRevision",
  "PolicyEpoch",
  "ReconcileMutationToken",
  "RepairThread",
  "ResponseRouteEpoch",
  "ResumeSourceWitness",
  "RetryFinalizationToken",
  "RetryProjectionToken",
  "RetryStartCommitToken",
  "Revision",
  "SessionMetadataRevision",
  "SessionReadToken",
  "SettingsRevision",
  "ShutdownScopeWhenShutdownToken",
  "SurfaceAdmissionLeaseId",
  "SurfaceAdmissionLeaseIdOrSurfaceOperationFence",
  "SurfaceBoundCaller",
  "SurfaceConnectionId",
  "SurfaceCursor",
  "SurfaceGenerationId",
  "SurfaceGoalFence",
  "SurfaceHostBoundCaller",
  "SurfaceOperationFence",
  "SurfaceOperationId",
  "SurfaceResponseGrantToken",
  "SurfaceResponseToken",
  "SurfaceTaskFence",
  "SurfaceWorkflowFence",
  "ThreadOwnerEpoch",
  "TrustRevision",
]);

const ACP_PROJECTION_DISPOSITIONS = new Set([
  "ExtensionOnly",
  "NoWireRetained",
  "PromptTerminal",
  "StandardExact",
  "StandardPlusExtensionMeta",
]);

const ACP_TERMINAL_DISPOSITIONS = new Set([
    "DeepAnvilNotAdmitted",
  "DeepAnvilBudgetExhausted",
  "DeepAnvilOperationFailed",
  "DeepAnvilOperationJoinFailed",
  "DeepAnvilOperationPanicked",
  "DeepAnvilRuntimeRestarted",
  "DeepAnvilTerminalDegraded",
  "PromptResponse::Cancelled",
  "PromptResponse::EndTurn",
  "PromptResponse::MaxTokens",
  "PromptResponse::MaxTurnRequests",
]);

const ACP_PROMPT_FAILURE_DISPOSITIONS = new Set([
  "DeepAnvilBusy",
  "DeepAnvilCapacityExceeded",
  "DeepAnvilInvalidInput",
]);

const TRANSITION_STATE_SETS = {
  operation_transitions: new Set([
    "Requested",
    "Admitted",
    "Admitted(GenerationStarted)",
    "Suspended",
    "Suspended(SuspensionRebasedAfterUnstartedResume)",
    "Finalizing",
    "Finalizing(SuspendedFinalizationCause)",
    "FinalizingDegraded",
    "Terminal",
    "Terminal(NotAdmitted)",
    "Terminal(RetryFinalization)",
    "Terminal(RetryProjectionTerminal)",
  ]),
  generation_transitions: new Set([
    "Reserved",
    "Started",
    "Stopped",
    "Stopped(NotStarted)",
    "Transferred",
  ]),
  task_status_transitions: new Set([
    "Absent",
    "Queued",
    "Running",
    "Paused",
    "Stopping",
    "Stopped",
    "Completed",
    "Failed",
    "Blocked",
    "ApprovalRequired",
    "Cancelled",
  ]),
  workflow_run_status_transitions: new Set([
    "Absent",
    "Queued",
    "Running",
    "Paused",
    "Stopping",
    "Stopped",
    "Completed",
    "Failed",
    "Cancelled",
    "AsyncLaunched",
  ]),
  workflow_phase_status_transitions: new Set([
    "Absent",
    "Running",
    "Stopped",
    "Completed",
    "Failed",
    "Cancelled",
  ]),
  workflow_agent_attempt_transitions: new Set([
    "Absent",
    "Pending",
    "Running",
    "Cached",
    "Completed",
    "Failed",
    "Cancelled",
  ]),
  subagent_status_transitions: new Set([
    "Absent",
    "Running",
    "Running(Progress)",
    "Completed",
    "Failed",
    "Blocked",
    "Cancelled",
  ]),
  acp_prompt_binding_transitions: new Set([
    "Decoded",
    "Reserved",
    "Bound",
    "TerminalGated",
    "ResponseWriting",
    "Completed",
    "TransportRetired",
  ]),
  jsonl_supervisor_transitions: new Set([
    "Open",
    "IngressClosed",
    "RoutesRetired",
    "ServicesSettled",
    "RuntimeShutdownPending",
    "Closed",
  ]),
  jsonl_permission_publication_transitions: new Set(["Registered", "Writing", "Published"]),
  jsonl_opaque_permission_entry_transitions: new Set([
    "Routed(Registered|Writing|Published)",
    "Routed(Writing|Published)",
    "CommittedPending",
    "Tombstoned(PermissionCommitted)",
    "Tombstoned(TransportRetired)",
  ]),
  jsonl_direct_interaction_entry_transitions: new Set([
    "Routed(Registered|Writing|Published)",
    "Routed(Writing|Published)",
    "CommittedPending",
    "Tombstoned(DirectInteractionCommitted)",
    "Tombstoned(TransportRetired)",
  ]),
};

const TUI_ENTRYPOINT_ANCHORS = new Map([
  ["slash.new", /SlashCommand::New|UserAction::NewSession/],
  ["slash.model_write", /SlashCommand::Model\(Some|KeyCode::(?:Tab|Enter)/],
  ["slash.model_read", /SlashCommand::Model\(None/],
  [
    "slash.mode_plan_and_backtab",
    /SlashCommand::Mode|SlashCommand::Plan|KeyCode::BackTab|cycle_approval_mode|model_mode::open|fn on_command/,
  ],
  [
    "full_access.confirmation",
    /request_settings_change|handle_full_access_confirmation_key/,
  ],
  ["slash.config", /SlashCommand::Config|fn on_command/],
  ["slash.cost", /SlashCommand::Cost/],
  ["slash.goal", /SlashCommand::Goal/],
  ["slash.workflow_run", /saved workflow|SlashCommand::WorkflowRun/],
  ["slash.workflow_and_agent_panels", /SlashCommand::WorkflowList|SlashCommand::AgentDashboard/],
  ["slash.skills_list", /SlashCommand::SkillList/],
  ["slash.dynamic_skill", /skill alias|SlashCommand::SkillRun/],
  ["slash.remember", /SlashCommand::Remember/],
  ["slash.compact", /SlashCommand::Compact/],
  ["slash.resume", /SlashCommand::Resume|"\/resume"/],
  ["slash.rewind", /SlashCommand::Rewind|"\/rewind"/],
  ["slash.trust_show", /TrustSlashCommand::Show/],
  ["slash.trust_mutation", /TrustSlashCommand::Add|TrustSlashCommand::Remove/],
  ["slash_menu.discovery", /update_slash_menu|available_commands|discover_saved_workflows/],
  ["dispatcher.route_action", /fn route_action/],
  ["approval_always", /fn resolve_approval_option|pending approval|TuiEvent::ApprovalNeeded/],
  ["interaction.user_input_submission", /submit_pending_user_input_response/],
  [
    "background_approval_reconstruction",
    /open_selected_background_approval_dialog|fn resolve_approval/,
  ],
  [
    "workflow_result_autosubmit",
    /WorkflowResultAvailable|submit_pending_workflow_notification|workflow_notification_turn_boundary/,
  ],
  [
    "background_task_callbacks",
    /submit_background_approval_response_for_tui|stop_task_for_tui|foreground_task_for_tui/,
  ],
  ["recovered_background_scan", /notify_recovered_background_approvals_for_tui/],
  ["startup_session_mcp", /needs_setup|startup_preloaded_transcript|initialize_registry/],
  ["session_picker_transition", /fn on_command|CommandSurface/],
  [
    "goal_callbacks",
    /fn update_goal_status_for_session|fn show_hosted_goal|fn resume_latest_active_goal_hosted|\bhandle_hosted_goal_action\s*\(/,
  ],
  [
    "mention_catalog_expansion",
    /SearchSessionOptions::new|fn refresh_catalog_async|KeyCode::(?:Tab|Enter)|fn prompt_for_model/,
  ],
  ["setup_api_key", /KeyCode::Enter/],
  ["app_state_update", /fn update\(&mut self, event: TuiEvent\)/],
  ["input_history", /fn load_input_history|fn append_input_history|fn record_prompt/],
  ["terminal_clipboard_notifications", /MouseEventKind::Up|pending_clipboard_copy|desktop_notifications/],
  ["renderer_runtime_events", /RendererRuntimeEventOwner|renderer_runtime\.handle\s*\(/],
  [
    "renderer_runtime_inbox",
    /RendererRuntimeInboxOwner|renderer_runtime_inbox\.pending\s*\(/,
  ],
  [
    "renderer_event_routing",
    /RendererIterationEventRouter|RendererIterationEventRouter::new\s*\(/,
  ],
  ["renderer_frame", /RendererFrameOwner|renderer_frame\.prepare_iteration\s*\(/],
  [
    "terminal_session_startup",
    /PendingTerminalSession|pending_terminal_session\.activate\s*\(/,
  ],
  [
    "terminal_session_lifecycle",
    /ActivatedTerminalSession|finish_tui_run\s*\(/,
  ],
  [
    "renderer_input_wake",
    /RendererInputWakeOwner|renderer_input_wake\.receive\s*\(/,
  ],
  [
    "renderer_input_routing",
    /RendererInputRouter|RendererInputRouter::new\s*\(/,
  ],
  [
    "renderer_interaction_acks",
    /RendererInteractionAckOwner|renderer_interaction_acks\.drain\s*\(/,
  ],
  ["renderer_loop", /RendererLoopOwner|RendererLoopOwner::new\s*\(/],
]);

const TUI_ENTRYPOINT_SOURCE_ANCHORS = new Map([
  [
    "terminal_clipboard_notifications",
    new Map([
      [
        "crates/deepanvil-tui/src/input_event_actions.rs",
        /MouseEventKind::Up\(MouseButton::Left\)\s*=>/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_frame.rs",
        /pub\(crate\)\s+fn\s+present_iteration[\s\S]*?state\.viewport\.pending_clipboard_copy\.take\(\)[\s\S]*?copy_clipboard\(&text\)/,
      ],
      [
        "crates/deepanvil-tui/src/hosted_submission.rs",
        /if\s+cfg\.desktop_notifications\s*\{\s*let\s+_\s*=\s*deepanvil_runtime::notify::notify\("DeepAnvil",\s*"Task completed"\)/,
      ],
      [
        "crates/deepanvil-tui/src/hosted_workflow.rs",
        /if\s+cfg\.desktop_notifications\s*\{\s*let\s+_\s*=\s*deepanvil_runtime::notify::notify\("DeepAnvil",\s*"Workflow launched"\)/,
      ],
    ]),
  ],
  [
    "session_picker_transition",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_session_lifecycle.rs",
        /pub\(crate\)\s+fn\s+handle_hosted_session_action\s*\(/,
      ],
      ["crates/deepanvil-tui/src/hosted_controller.rs", /\bhandle_hosted_session_action\s*\(/],
      [
        "crates/deepanvil-tui/src/app.rs",
        /TuiAgentRuntime::spawn_hosted\(\s*action_rx,\s*event_tx\.clone\(\),\s*MAX_SUPERVISED_TUI_TASKS,\s*agent_controller,\s*move \|agent_controller, command_rx, host\| \{\s*hosted_tui_controller_loop\s*\(/,
      ],
    ]),
  ],
  [
    "goal_callbacks",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_session_lifecycle.rs",
        /pub\(crate\)\s+fn\s+resume_latest_active_goal_hosted\s*\(/,
      ],
      [
        "crates/deepanvil-tui/src/hosted_goal.rs",
        /pub\(crate\)\s+fn\s+handle_hosted_goal_action\s*\(/,
      ],
      ["crates/deepanvil-tui/src/hosted_controller.rs", /\bhandle_hosted_goal_action\s*\(/],
    ]),
  ],
  [
    "renderer_runtime_events",
    new Map([
      [
        "crates/deepanvil-tui/src/renderer_event_router.rs",
        /self\.runtime\.handle\(\s*tui_event,\s*self\.state,\s*self\.config,\s*self\.action_tx,\s*self\.pending_workflow_notifications,\s*self\.textarea,\s*self\.vim_state,\s*self\.theme,\s*self\.presentation,\s*\);/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_runtime.rs",
        /pub\(crate\)\s+fn\s+handle\s*\([\s\S]*?match\s+accept_attached_tui_event\s*\([\s\S]*?self\.pending_initial_prompt\.take\(\)[\s\S]*?tui_event\s*=>\s*\{\s*handle_runtime_event\s*\(/,
      ],
    ]),
  ],
  [
    "renderer_runtime_inbox",
    new Map([
      [
        "crates/deepanvil-tui/src/app.rs",
        /let\s+renderer_runtime_inbox\s*=\s*RendererRuntimeInboxOwner::new\(pending_event_rx\);[\s\S]*?finish_tui_run\(\s*renderer_result,\s*\|\|\s*renderer_runtime\.shutdown\(\),\s*\|\|\s*renderer_runtime_inbox\.shutdown\(\),\s*\|\|\s*agent_runtime\.shutdown\(\),\s*\)\?;/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_loop.rs",
        /frame\.run_iteration\([\s\S]*?runtime_inbox\.pending\(\)/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_runtime_inbox.rs",
        /pub\(crate\)\s+struct\s+RendererRuntimeInboxOwner\s*\{\s*events:\s*TuiEventReceiver,\s*buffered:\s*Mutex<Option<TuiEvent>>,\s*\}[\s\S]*?pub\(crate\)\s+fn\s+new\(events:\s*TuiEventReceiver\)\s*->\s*Self\s*\{\s*Self\s*\{\s*events,\s*buffered:\s*Mutex::new\(None\),\s*\}\s*\}[\s\S]*?pub\(crate\)\s+fn\s+pending\(&self\)\s*->\s*CoalescedRuntimeEvents<'_>[\s\S]*?events:\s*self\.events\.try_iter\(\),[\s\S]*?pub\(crate\)\s+fn\s+shutdown\(self\)\s*\{\s*drop\(self\.events\);\s*\}[\s\S]*?pub\(crate\)\s+struct\s+CoalescedRuntimeEvents<'a>[\s\S]*?impl\s+Iterator\s+for\s+CoalescedRuntimeEvents<'_>[\s\S]*?#\[cfg\(test\)\]\s*mod\s+tests/,
      ],
    ]),
  ],
  [
    "renderer_event_routing",
    new Map([
      [
        "crates/deepanvil-tui/src/renderer_loop.rs",
        /RendererIterationEventRouter::new\(\s*runtime,\s*state,\s*config,\s*shared_config,\s*action_tx,\s*pending_workflow_notifications,\s*preloaded_transcript,\s*textarea,\s*vim_state,\s*theme,\s*presentation,\s*initial_prompt,\s*\)\s*\.route\(event,\s*Instant::now\(\),\s*\|\|\s*clear_terminal\(terminal\)\)/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_event_router.rs",
        /pub\(crate\)\s+struct\s+RendererIterationEventRouter[\s\S]*?pub\(crate\)\s+fn\s+new\([\s\S]*?Self\s*\{\s*runtime,[\s\S]*?initial_prompt,\s*\}[\s\S]*?pub\(crate\)\s+fn\s+route\([\s\S]*?match\s+event\s*\{\s*IterationEvent::Input\(input\)\s*=>[\s\S]*?IterationEvent::Runtime\(tui_event\)\s*=>\s*\{[\s\S]*?Ok\(None\)\s*\}[\s\S]*?#\[cfg\(test\)\]\s*mod\s+tests/,
      ],
    ]),
  ],
  [
    "renderer_frame",
    new Map([
      [
        "crates/deepanvil-tui/src/renderer_loop.rs",
        /frame:\s*RendererFrameOwner::new\([\s\S]*?frame\.prepare_iteration\([\s\S]*?frame\.run_iteration\([\s\S]*?frame\.present_iteration\(/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_frame.rs",
        /pub\(crate\)\s+fn\s+prepare_iteration\s*\([\s\S]*?state\.poll_edit_highlight_results\(\)[\s\S]*?let\s+animation_active\s*=[\s\S]*?state\.copy_notice_at\(now\)\.is_none\(\)[\s\S]*?state\.advance_tick\(\)[\s\S]*?presentation\.advance_tick\(\)[\s\S]*?state\.apply_drag_edge_scroll\(\)[\s\S]*?self\.scheduler\.did_animate\(now\)[\s\S]*?self\s*\.scheduler\s*\.poll_timeout\(now,\s*animation_active\)[\s\S]*?pub\(crate\)\s+fn\s+run_iteration[\s\S]*?run_event_loop_iteration\([\s\S]*?pub\(crate\)\s+fn\s+present_iteration[\s\S]*?state\.viewport\.pending_clipboard_copy\.take\(\)[\s\S]*?write_pending\(terminal,\s*presentation,\s*state\.status\)[\s\S]*?terminal\s*\.draw\([\s\S]*?self\.scheduler\.did_draw\(draw_at\)/,
      ],
    ]),
  ],
  [
    "terminal_session_startup",
    new Map([
      [
        "crates/deepanvil-tui/src/app.rs",
        /let\s+pending_terminal_session\s*=\s*PendingTerminalSession::start\([\s\S]*?TuiAgentRuntime::spawn_hosted\([\s\S]*?pending_terminal_session\.fail_after_agent_startup\(error\)[\s\S]*?pending_terminal_session\.activate\(\)/,
      ],
      [
        "crates/deepanvil-tui/src/terminal_session.rs",
        /pub\(crate\)\s+struct\s+PendingTerminalSession[\s\S]*?pub\(crate\)\s+fn\s+start\s*\([\s\S]*?InputRuntime::start\([\s\S]*?Theme::resolve\([\s\S]*?input_runtime\.events\(\)\.clone\(\)[\s\S]*?input_runtime\.focus_events\(\)\.clone\(\)[\s\S]*?input_runtime\.controls\(\)\.clone\(\)[\s\S]*?TerminalPresentationProfile::from_env\(\)[\s\S]*?TerminalPresentation::new\([\s\S]*?CapabilityBackend::new\([\s\S]*?pub\(crate\)\s+fn\s+fail_after_agent_startup[\s\S]*?finish_startup_failure_with\([\s\S]*?pub\(crate\)\s+fn\s+activate\s*\([\s\S]*?InlineTerminal::new,\s*clear_terminal,/,
      ],
    ]),
  ],
  [
    "terminal_session_lifecycle",
    new Map([
      [
        "crates/deepanvil-tui/src/app.rs",
        /^(?![\s\S]*\binitialize_terminal_presentation\b)[\s\S]*?let\s+renderer_result\s*=\s*match\s+pending_terminal_session\.activate\(\)\s*\{\s*Ok\(terminal_session\)\s*=>\s*terminal_session\.run\(\s*MAX_INPUT_EVENTS_PER_BATCH,\s*state\.status,\s*\(&mut\s+state,\s*&mut\s+textarea\),\s*\|terminal,\s*theme,\s*context\|\s*\{\s*let\s+\(state,\s*textarea\)\s*=\s*context;\s*terminal\s*\.draw\(\|f\|\s*ui::render\(f,\s*state,\s*textarea,\s*theme\)\)\s*\.map\(\|_\|\s*\(\)\)\s*\},\s*\|terminal,\s*presentation,\s*renderer_input_wake,\s*theme,\s*context\|\s*\{[\s\S]*?\},\s*\),\s*Err\(error\)\s*=>\s*Err\(error\),\s*\};\s*let\s+exit_code\s*=\s*finish_tui_run\(\s*renderer_result,\s*\|\|\s*renderer_runtime\.shutdown\(\),\s*\|\|\s*renderer_runtime_inbox\.shutdown\(\),\s*\|\|\s*agent_runtime\.shutdown\(\),\s*\)\?;/,
      ],
      [
        "crates/deepanvil-tui/src/terminal_session.rs",
        /pub\(crate\)\s+struct\s+ActivatedTerminalSession<[\s\S]*?input_receivers:\s*TerminalInputReceivers,[\s\S]*?terminal:\s*Terminal,[\s\S]*?presentation:\s*TerminalPresentation,[\s\S]*?input:\s*Input,[\s\S]*?fn\s+run_with<R,\s*Context>\([\s\S]*?mut\s+context:\s*Context,[\s\S]*?let\s+input_wake\s*=[\s\S]*?with_terminal_presentation_cleanup\([\s\S]*?initialize\(terminal,\s*presentation,\s*&theme,\s*&mut\s+context\)\?;\s*body\(terminal,\s*presentation,\s*&input_wake,\s*&theme,\s*&mut\s+context\)[\s\S]*?finish_terminal_presentation\([\s\S]*?pub\(crate\)\s+fn\s+run<R,\s*Context>\([\s\S]*?initial_status:\s*AppStatus,[\s\S]*?context:\s*Context,[\s\S]*?draw_initial:[\s\S]*?self\.run_with\(\s*max_input_events,\s*context,\s*\|terminal,\s*presentation,\s*theme,\s*context\|\s*\{\s*initialize_terminal_presentation\(\s*terminal,\s*\|terminal\|\s*\{\s*let\s+_\s*=\s*presentation\s*\.write_pending\(terminal\.backend_mut\(\)\.inner_mut\(\),\s*initial_status\);\s*Ok\(\(\)\)\s*\},\s*\|terminal\|\s*draw_initial\(terminal,\s*theme,\s*context\),\s*\)\s*\},\s*body,[\s\S]*?InputRuntime::finish/,
      ],
      [
        "crates/deepanvil-tui/src/presentation.rs",
        /pub\(crate\)\s+fn\s+finish_terminal_presentation<T>\([\s\S]*?let\s+reset_result\s*=\s*reset_title\(&mut terminal\);\s*drop_terminal\(terminal\);\s*let\s+finish_result\s*=\s*finish_input\(\);\s*reset_result\.and\(finish_result\)[\s\S]*?pub\(crate\)\s+fn\s+with_terminal_presentation_cleanup<T,\s*R>\([\s\S]*?let\s+result\s*=\s*body\(&mut resource\);\s*let\s+cleanup_result\s*=\s*cleanup\(resource\);\s*match\s+result\s*\{\s*Err\(error\)\s*=>\s*Err\(error\),\s*Ok\(value\)\s*=>\s*cleanup_result\.map\(\|\(\)\|\s*value\),\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/tui_run_lifecycle.rs",
        /pub\(crate\)\s+fn\s+finish_tui_run<R>\([\s\S]*?shutdown_renderer\(\);\s*shutdown_inbox\(\);\s*let\s+agent_result\s*=\s*shutdown_agent\(\);\s*match\s+renderer_result\s*\{\s*Err\(error\)\s*=>\s*Err\(error\),\s*Ok\(value\)\s*=>\s*agent_result\.map\(\|\(\)\|\s*value\),\s*\}/,
      ],
    ]),
  ],
  [
    "renderer_input_wake",
    new Map([
      [
        "crates/deepanvil-tui/src/terminal_session.rs",
        /let\s+input_wake\s*=\s*RendererInputWakeOwner::new\(input_receivers,\s*max_input_events\);[\s\S]*?body\(terminal,\s*presentation,\s*&input_wake,\s*&theme,\s*&mut\s+context\)/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_loop.rs",
        /let\s+mut\s+raw_input\s*=\s*if\s+deferred_input\.is_empty\(\)\s*\{\s*input_wake\.receive\(poll_timeout,\s*\|\|\s*frame\.resume\(terminal,\s*presentation\)\)\?\s*\}\s*else\s*\{\s*std::mem::take\(&mut\s+deferred_input\)\s*\};/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_input_wake.rs",
        /pub\(crate\)\s+struct\s+RendererInputWakeOwner[\s\S]*?pub\(crate\)\s+fn\s+new\s*\([\s\S]*?receivers\.into_parts\(\)[\s\S]*?pub\(crate\)\s+fn\s+receive\s*\([\s\S]*?receive_prioritized_input_or_control\([\s\S]*?filter\(should_queue_input_event\)[\s\S]*?InputWake::Suspend[\s\S]*?acknowledge\.send\(\(\)\)\.map_err[\s\S]*?self\.controls\.recv\(\)[\s\S]*?InputControl::Resumed[\s\S]*?resume\(\)\?[\s\S]*?Ok\(InputControl::Suspend\s*\{\s*acknowledge\s*\}\)\s*=>\s*\{\s*let _ = acknowledge\.send\(\(\)\);[\s\S]*?terminal input runtime disconnected while suspended[\s\S]*?InputWake::Resumed[\s\S]*?terminal input runtime disconnected[\s\S]*?#\[cfg\(test\)\]\s*mod\s+tests/,
      ],
    ]),
  ],
  [
    "renderer_input_routing",
    new Map([
      [
        "crates/deepanvil-tui/src/renderer_event_router.rs",
        /RendererInputRouter::new\(\s*self\.state,\s*self\.config,\s*self\.shared_config,\s*self\.action_tx,\s*self\.preloaded_transcript,\s*self\.textarea,\s*self\.vim_state,\s*self\.theme,\s*self\.presentation,\s*self\.initial_prompt,\s*\)\s*\.route\(input,\s*now,\s*clear_terminal\)/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_input_router.rs",
        /pub\(crate\)\s+struct\s+RendererInputRouter[\s\S]*?pub\(crate\)\s+fn\s+new\s*\([\s\S]*?fn\s+route_scroll\s*\([\s\S]*?flush_pending_insert_escape_before_non_key\([\s\S]*?self\.vim_state\.cancel_pending_command\(\);[\s\S]*?handle_scroll_lines\(self\.state,\s*lines,\s*now\);[\s\S]*?pub\(crate\)\s+fn\s+route\s*\([\s\S]*?match\s+input\s*\{[\s\S]*?BatchedInputEvent::ScrollLines\(lines\)\s*=>\s*\{\s*self\.route_scroll\(lines,\s*None,\s*now\);[\s\S]*?BatchedInputEvent::ScrollAt\s*\{\s*lines,\s*column,\s*row\s*\}\s*=>\s*\{\s*self\.route_scroll\(\s*lines,\s*Some\(ratatui::layout::Position::new\(column,\s*row\)\),\s*now,?\s*\);[\s\S]*?BatchedInputEvent::Event\(event\)\s*=>\s*\{[\s\S]*?consume_focus_event\(&event,\s*self\.presentation\)[\s\S]*?return\s+Ok\(None\);[\s\S]*?resolve_pending_insert_escape_before_routing\([\s\S]*?==\s*PendingInsertEscapeRouting::Consumed[\s\S]*?return\s+Ok\(None\);[\s\S]*?matches!\(event,\s*Event::Paste\(_\)\)[\s\S]*?flush_pending_insert_escape_before_non_key\([\s\S]*?handle_paste_event\([\s\S]*?self\.vim_state\.cancel_pending_command\(\);[\s\S]*?return\s+Ok\(None\);[\s\S]*?handle_resize_event\(&event,\s*self\.state\)[\s\S]*?return\s+Ok\(None\);[\s\S]*?matches!\(event,\s*Event::Mouse\(_\)\)[\s\S]*?flush_pending_insert_escape_before_non_key\([\s\S]*?match\s+handle_mouse_event\([\s\S]*?MouseFlow::Handled\s*=>\s*\{\s*crate::surfaces::schedule::request_records\(self\.state,\s*self\.action_tx\);\s*self\.vim_state\.cancel_pending_command\(\);\s*return\s+Ok\(None\);[\s\S]*?MouseFlow::SyntheticEnter\s*=>\s*\{\s*self\.vim_state\.cancel_pending_command\(\);\s*let\s+key\s*=\s*KeyEvent::new\(KeyCode::Enter,\s*KeyModifiers::NONE\);\s*let\s+event\s*=\s*Event::Key\(key\);\s*return\s+self\.route_status_key\(&event,\s*&key,\s*&mut\s+clear_terminal\);[\s\S]*?let\s+Event::Key\(key\)\s*=\s*&event\s+else[\s\S]*?match\s+handle_key_event_preflight\([\s\S]*?KeyEventFlow::Continue\s*=>\s*return\s+Ok\(None\),\s*KeyEventFlow::Exit\(code\)\s*=>\s*return\s+Ok\(Some\(code\)\),\s*KeyEventFlow::Unhandled\s*=>\s*\{\}[\s\S]*?self\.route_status_key\(&event,\s*key,\s*&mut\s+clear_terminal\)[\s\S]*?fn\s+route_status_key\s*\([\s\S]*?match\s+handle_status_key\([\s\S]*?StatusKeyFlow::Continue\s*=>\s*Ok\(None\),\s*StatusKeyFlow::Exit\(code\)\s*=>\s*Ok\(Some\(code\)\),[\s\S]*?#\[cfg\(test\)\]\s*mod\s+tests/,
      ],
    ]),
  ],
  [
    "renderer_interaction_acks",
    new Map([
      [
        "crates/deepanvil-tui/src/app.rs",
        /let\s+renderer_interaction_acks\s*=\s*RendererInteractionAckOwner::new\(agent_runtime\.interaction_ack_receiver\(\)\);/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_loop.rs",
        /if\s+interaction_acks\.drain\(state,\s*textarea,\s*vim_state,\s*theme\)\s*\{\s*frame\.mark_dirty\(\);\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_interaction_acks.rs",
        /pub\(crate\)\s+struct\s+RendererInteractionAckOwner\s*\{\s*acknowledgements:\s*Receiver<InteractionResponseAck>,\s*\}[\s\S]*?pub\(crate\)\s+fn\s+new\(acknowledgements:\s*Receiver<InteractionResponseAck>\)\s*->\s*Self\s*\{\s*Self\s*\{\s*acknowledgements\s*\}\s*\}[\s\S]*?pub\(crate\)\s+fn\s+drain\s*\([\s\S]*?let\s+mut\s+received\s*=\s*false;\s*for\s+acknowledgement\s+in\s+self\.acknowledgements\.try_iter\(\)\s*\{\s*handle_interaction_response_ack\(acknowledgement,\s*state,\s*textarea,\s*vim_state,\s*theme\);\s*received\s*=\s*true;\s*\}\s*received\s*\}[\s\S]*?#\[cfg\(test\)\]\s*mod\s+tests/,
      ],
    ]),
  ],
  [
    "renderer_loop",
    new Map([
      [
        "crates/deepanvil-tui/src/app.rs",
        /let\s+\(state,\s*textarea\)\s*=\s*context;\s*let\s+exit_code\s*=\s*RendererLoopOwner::new\(\s*Instant::now\(\),\s*FRAME_INTERVAL,\s*ANIMATION_INTERVAL,\s*MAX_RUNTIME_EVENTS_PER_BATCH,\s*renderer_input_wake,\s*&renderer_interaction_acks,\s*&renderer_runtime_inbox,\s*&mut\s+renderer_runtime,\s*state,\s*&mut\s+config,\s*&shared_config,\s*&action_tx,\s*&pending_workflow_notifications,\s*&preloaded_transcript,\s*textarea,\s*&mut\s+vim_state,\s*theme,\s*presentation,\s*&initial_prompt,\s*&workspace_root,\s*\)\s*\.run\(\s*terminal,\s*clear_terminal_scrollback,\s*clipboard::copy_to_clipboard,\s*\|terminal, presentation, status\|\s*\{\s*let\s+_\s*=\s*presentation\.write_pending\(terminal\.backend_mut\(\)\.inner_mut\(\), status\);\s*\},\s*\)\?;/,
      ],
      [
        "crates/deepanvil-tui/src/renderer_loop.rs",
        /pub\(crate\)\s+struct\s+RendererLoopOwner[\s\S]*?frame:\s*RendererFrameOwner[\s\S]*?pub\(crate\)\s+fn\s+new\([\s\S]*?frame:\s*RendererFrameOwner::new\([\s\S]*?pub\(crate\)\s+fn\s+run<[\s\S]*?loop\s*\{\s*let\s+now\s*=\s*Instant::now\(\);\s*if\s+state\.command_surface\.is_none\(\)\s*&&\s*state\.confirm\.is_none\(\)\s*&&\s*flush_expired_insert_escape\([\s\S]*?frame\.mark_dirty\(\);\s*\}\s*let\s+poll_timeout\s*=\s*frame\.prepare_iteration\([\s\S]*?let\s+mut\s+raw_input\s*=\s*if\s+deferred_input\.is_empty\(\)\s*\{\s*input_wake\.receive\([\s\S]*?if\s+interaction_acks\.drain\([\s\S]*?frame\.mark_dirty\(\);\s*\}[\s\S]*?let\s+input_events\s*=\s*coalesce_input_events_with_offsets\(raw_input\.iter\(\)\.cloned\(\),\s*3,[\s\S]*?let\s+iteration\s*=\s*frame\.run_iteration\(\s*input_events\s*\.into_iter\(\)\s*\.take_while\(\|_\|\s*barrier\.get\(\)\.is_none\(\)\),\s*runtime_inbox\.pending\(\),\s*usize::MAX,\s*max_runtime_events,\s*Instant::now,[\s\S]*?RendererIterationEventRouter::new\([\s\S]*?\.route\(event,\s*Instant::now\(\),\s*\|\|\s*clear_terminal\(terminal\)\)[\s\S]*?runtime\.sync_composer\([\s\S]*?if\s+let\s+Some\(code\)\s*=\s*iteration\.exit_code\s*\{\s*return\s+Ok\(code\);\s*\}\s*frame\.present_iteration\([\s\S]*?#\[cfg\(test\)\]\s*mod\s+tests/,
      ],
    ]),
  ],
]);

const TUI_ACTION_SOURCE_ANCHORS = new Map([
  [
    "StartSideConversation",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_controller.rs",
        /\bHostedSideAction::Start\s*\{\s*prompt\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/hosted_side.rs",
        /\bHostedSideAction::Start\s*\{\s*prompt\s*\}\s*=>/,
      ],
    ]),
  ],
  [
    "ToggleSideConversation",
    new Map([
      ["crates/deepanvil-tui/src/hosted_controller.rs", /\bHostedSideAction::Toggle\b/],
      ["crates/deepanvil-tui/src/hosted_side.rs", /\bHostedSideAction::Toggle\s*=>/],
    ]),
  ],
  [
    "CloseSideConversation",
    new Map([
      ["crates/deepanvil-tui/src/hosted_controller.rs", /\bHostedSideAction::Close\b/],
      ["crates/deepanvil-tui/src/hosted_side.rs", /\bHostedSideAction::Close\s*=>/],
    ]),
  ],
  [
    "Remember",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_controller.rs",
        /\bHostedContextAction::Remember\s*\{\s*scope\s*,\s*note\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/hosted_context.rs",
        /\bHostedContextAction::Remember\s*\{\s*scope\s*,\s*note\s*\}\s*=>/,
      ],
    ]),
  ],
  [
    "Compact",
    new Map([
      ["crates/deepanvil-tui/src/hosted_controller.rs", /\bHostedContextAction::Compact\b/],
      ["crates/deepanvil-tui/src/hosted_context.rs", /\bHostedContextAction::Compact\s*=>/],
    ]),
  ],
  [
    "Backtrack",
    new Map([
      ["crates/deepanvil-tui/src/hosted_controller.rs", /\bHostedContextAction::Backtrack\b/],
      ["crates/deepanvil-tui/src/hosted_context.rs", /\bHostedContextAction::Backtrack\s*=>/],
    ]),
  ],
  [
    "RunWorkflow",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_controller.rs",
        /\bHostedWorkflowAction::Run\s*\{\s*name\s*,\s*args\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/hosted_workflow.rs",
        /\bHostedWorkflowAction::Run\s*\{\s*name\s*,\s*args\s*\}\s*=>/,
      ],
    ]),
  ],
  [
    "ResumeOperation",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_controller.rs",
        /\bHostedOperationAction::Resume\s*\{\s*operation_id\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/hosted_operation.rs",
        /\bHostedOperationAction::Resume\s*\{\s*operation_id\s*\}\s*=>/,
      ],
    ]),
  ],
  [
    "CancelOperation",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_controller.rs",
        /\bHostedOperationAction::Cancel\s*\{\s*operation_id\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/hosted_operation.rs",
        /\bHostedOperationAction::Cancel\s*\{\s*operation_id\s*\}\s*=>/,
      ],
    ]),
  ],
  [
    "ImplementApprovedPlan",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_controller.rs",
        /\bHostedPlanAction::ImplementApproved\s*\{\s*prompt\s*,\s*approval_mode\s*,?\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/hosted_plan.rs",
        /\bHostedPlanAction::ImplementApproved\s*\{\s*prompt\s*,\s*approval_mode\s*,?\s*\}\s*=>/,
      ],
    ]),
  ],
  [
    "ResolveBackgroundApproval",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_controller.rs",
        /\bHostedTaskAction::ResolveBackgroundApproval\s*\{\s*id\s*,\s*approved\s*,\s*confirmed_mcp_definition_digest\s*,\s*kept_rule\s*,\s*by_the_mode\s*,?\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/background_tasks.rs",
        /\bHostedTaskAction::ResolveBackgroundApproval\s*\{\s*id\s*,\s*approved\s*,\s*confirmed_mcp_definition_digest\s*,\s*kept_rule\s*,\s*by_the_mode\s*,?\s*\}\s*=>/,
      ],
    ]),
  ],
  [
    "StopTask",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_controller.rs",
        /\bHostedTaskAction::Stop\s*\{\s*task_id\s*\}/,
      ],
      [
        "crates/deepanvil-tui/src/background_tasks.rs",
        /\bHostedTaskAction::Stop\s*\{\s*task_id\s*\}\s*=>/,
      ],
    ]),
  ],
  [
    "ForegroundTask",
    new Map([
      [
        "crates/deepanvil-tui/src/hosted_controller.rs",
        /\bHostedTaskAction::Foreground\s*\{\s*task_id\s*\}/,
      ],
