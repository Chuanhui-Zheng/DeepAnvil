#!/usr/bin/env node

import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import * as validator from "./validate-runtime-surface-contract.mjs";

const {
  assertNoProductionRuntimeSurfaceSiblingGlobs,
  assertNoTuiOwnerTypeImportsFromTypes,
  parseManifestText,
  parseRuntimeSurfacePublicExports,
  parseSurfaceFacadeExports,
  unstableSurfaceReferenceLines,
  validateArtifactBundle,
  validateArtifactDigest,
  validateCurrentInventories,
  validateManifestStructure,
  validateNoLegacyInteractionSymbols,
  validateRuntimeSurfaceContract,
} = validator;

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const manifestPath = path.join(
  repoRoot,
  "docs/superpowers/specs/2026-07-21-runtime-owned-typed-surface-private-contract.manifest.json",
);
const digestPath = path.join(
  repoRoot,
  "docs/superpowers/specs/2026-07-21-runtime-owned-typed-surface-private-contract.digest.json",
);
const baseline = JSON.parse(readFileSync(manifestPath, "utf8"));
const productionMutationSites = [
  ...validator.scanTuiMutationEntrypoints({ repoRoot }),
];

function cloneManifest() {
  return structuredClone(baseline);
}

function expectFailure(label, run, pattern) {
  assert.throws(run, pattern, label);
}

function validateCandidate(manifest) {
  return validateManifestStructure(manifest, { reviewedManifest: baseline });
}

function expectReviewedDrift(label, mutate) {
  const manifest = cloneManifest();
  mutate(manifest);
  expectFailure(label, () => validateCandidate(manifest), /reviewed manifest .* drift/);
}

expectFailure(
  "wildcard runtime-surface exports are rejected",
  () => parseRuntimeSurfacePublicExports("pub use commands::*;"),
  /public exports must be explicit.*commands::\*/,
);

assert.deepEqual(
  parseRuntimeSurfacePublicExports(
    "pub use commands::{AdmissionOutput, SurfaceCommand};\npub use store::{SurfaceStore};",
  ),
  {
    commands: ["AdmissionOutput", "SurfaceCommand"],
    store: ["SurfaceStore"],
  },
);
assert.deepEqual(parseRuntimeSurfacePublicExports("pub use host::RuntimeHost;"), {
  host: ["RuntimeHost"],
});
assert.deepEqual(
  parseRuntimeSurfacePublicExports("pub use commands::{SurfaceCommand, AdmissionOutput};"),
  { commands: ["AdmissionOutput", "SurfaceCommand"] },
  "export inventory is independent of Rust import formatting",
);
expectFailure(
  "normalizing export order must not hide duplicate identifiers",
  () => parseRuntimeSurfacePublicExports("pub use host::{RuntimeHost, RuntimeHost};"),
  /duplicate/,
);
assert.deepEqual(
  parseSurfaceFacadeExports(
    "pub mod surface { pub use crate::runtime_surface::{SurfaceCursor, SurfaceEvent}; }",
  ),
  ["SurfaceCursor", "SurfaceEvent"],
);
expectFailure(
  "wildcard surface facade exports are rejected",
  () => parseSurfaceFacadeExports("pub use crate::runtime_surface::*;"),
  /facade exports must be explicit/,
);

expectFailure(
  "production sibling globs are rejected",
  () => assertNoProductionRuntimeSurfaceSiblingGlobs("use super::*;", "commands"),
  /production imports must be explicit.*use super::\*/,
);
assert.doesNotThrow(() =>
  assertNoProductionRuntimeSurfaceSiblingGlobs(
    "#[cfg(test)]\nmod tests { use super::*; }",
    "commands",
  ),
);

assert.deepEqual(
  unstableSurfaceReferenceLines(
    "// unstable_surface in a comment\nconst NAME: &str = \"unstable_surface\";\nuse crate::unstable_surface::SurfaceCursor;",
  ),
  [3],
);

{
  const relativePath = "crates/deepanvil-runtime/src/runtime_surface/interaction.rs";
  assert.deepEqual(
    validateNoLegacyInteractionSymbols({
      repoRoot,
      sourcePaths: [relativePath],
      sourceOverrides: new Map([
        [relativePath, "pub struct SurfaceInteractionRequest;"],
        ["target/generated.rs", "pub struct RuntimePendingInteractionStore;"],
        [
          "flux/changes/example/tech_spec.rs",
          "pub struct RuntimePendingInteractionRecord;",
        ],
      ]),
    }),
    [],
    "legacy interaction deletion gate only scans the explicit checked-in Rust source scope",
  );
}

for (const [symbol, source] of [
  ["RuntimePendingInteractionStore", "pub struct RuntimePendingInteractionStore;"],
  ["RuntimePendingInteractionRecord", "pub struct RuntimePendingInteractionRecord;"],
  [
    "with_pending_interactions",
    "impl HostedTurnRequest { fn with_pending_interactions(self) -> Self { self } }",
  ],
]) {
  const relativePath = "crates/deepanvil-runtime/src/synthetic_legacy_interaction.rs";
  expectFailure(
    `${symbol} is rejected by the legacy interaction deletion gate`,
    () =>
      validateNoLegacyInteractionSymbols({
        repoRoot,
        sourcePaths: [relativePath],
        sourceOverrides: new Map([[relativePath, source]]),
      }),
    new RegExp(`${relativePath.replaceAll("/", "\\/")}:1: ${symbol}`),
  );
}

for (const excludedPath of [
  "target/generated.rs",
  "flux/changes/example/tech_spec.rs",
  "crates/../flux/changes/example/tech_spec.rs",
  "crates/generated/legacy.rs",
]) {
  expectFailure(
    `${excludedPath} cannot be added to the legacy interaction deletion gate source scope`,
    () =>
      validateNoLegacyInteractionSymbols({
        repoRoot,
        sourcePaths: [excludedPath],
        sourceOverrides: new Map([[excludedPath, "pub struct SurfaceInteractionRequest;"]]),
      }),
    /source must be checked-in Rust under crates\//,
  );
}

function appSourceOverride(extraSource) {
  const relativePath = "crates/deepanvil-tui/src/app.rs";
  const absolutePath = path.join(repoRoot, relativePath);
  return new Map([[relativePath, `${readFileSync(absolutePath, "utf8")}\n${extraSource}\n`]]);
}

function sourceOverride(relativePath, source) {
  return new Map([[relativePath, source]]);
}

expectFailure(
  "TUI owner types cannot be imported from types.rs",
  () =>
    assertNoTuiOwnerTypeImportsFromTypes({
      repoRoot,
      sourceOverrides: sourceOverride(
        "crates/deepanvil-tui/src/app.rs",
        "use crate::types::{AppState, UserAction};",
      ),
    }),
  /TUI owner types must be imported from their owner modules, not crate::types:[\s\S]*UserAction/,
);

expectFailure(
  "TUI owner wildcard imports cannot be imported from types.rs",
  () =>
    assertNoTuiOwnerTypeImportsFromTypes({
      repoRoot,
      sourceOverrides: sourceOverride(
        "crates/deepanvil-tui/src/app.rs",
        "use crate::types::*;",
      ),
    }),
  /TUI owner types must be imported from their owner modules, not crate::types:[\s\S]*wildcard owner import/,
);

expectFailure(
  "TUI owner qualified paths cannot use types.rs",
  () =>
    assertNoTuiOwnerTypeImportsFromTypes({
      repoRoot,
      sourceOverrides: sourceOverride(
        "crates/deepanvil-tui/src/app.rs",
        "fn uses_owner() { let _ = crate::types::ChatMessage::System(String::new()); }",
      ),
    }),
  /TUI owner types must be imported from their owner modules, not crate::types:[\s\S]*crate::types::ChatMessage/,
);

function expectUnlistedRuntimeMutation(label, functionName, body) {
  expectFailure(
    label,
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: appSourceOverride(`fn ${functionName}() { ${body} }`),
      }),
    new RegExp(`unlisted mutation-capable TUI entrypoint ${functionName}`),
  );
}

for (const [id, relativePath, anchor, replacement] of [
  [
    "task.registry",
    "crates/deepanvil-runtime/src/tasks.rs",
    /pub\(crate\)\s+fn\s+with_terminal_main_session_reconciliation\s*</,
    "pub(crate) fn removed_terminal_main_session_reconciliation<",
  ],
  [
    "task.reconciliation_commit_authority",
    "crates/deepanvil-runtime/src/runtime_surface/commit.rs",
    /pub\(crate\)\s+fn\s+commit_terminal_task_reconciliation_batch\s*\(/,
    "pub(crate) fn removed_terminal_task_reconciliation_batch(",
  ],
  [
    "task.active_adoption_registry_receipt",
    "crates/deepanvil-runtime/src/tasks.rs",
    /pub\(crate\)\s+fn\s+with_active_main_session_adoption\s*</,
    "pub(crate) fn removed_active_main_session_adoption<",
  ],
  [
    "task.active_adoption_commit_authority",
    "crates/deepanvil-runtime/src/runtime_surface/commit.rs",
    /pub\(crate\)\s+fn\s+commit_active_task_adoption_batch\s*\(/,
    "pub(crate) fn removed_active_task_adoption_batch(",
  ],
]) {
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  assert.match(source, anchor, `${id} production fixture must contain its anchor`);
  expectFailure(
    `${id} production anchor cannot disappear while manifest references remain`,
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: sourceOverride(relativePath, source.replace(anchor, replacement)),
      }),
    new RegExp(`${id.replaceAll(".", "\\.")} source does not contain its reviewed production anchor`),
  );
  expectFailure(
    `${id} import test and enum decoys cannot replace the production anchor`,
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: sourceOverride(
          relativePath,
          `${source.replace(anchor, replacement)}\nuse crate::${id.replaceAll(".", "_")};\n#[cfg(test)] fn ${id.replaceAll(".", "_")}() {}\nenum ${id.replaceAll(".", "_")}Marker { Present }`,
        ),
      }),
    new RegExp(`${id.replaceAll(".", "\\.")} source does not contain its reviewed production anchor`),
  );
}

for (const relativePath of [
  "crates/deepanvil-runtime/tests/surface_contracts/runtime_surface_manifest.rs",
  "crates/deepanvil-tui/src/surface_boundary_tests.rs",
]) {
  assert.doesNotMatch(
    readFileSync(path.join(repoRoot, relativePath), "utf8"),
    /std::process::Command|Command::new\s*\(|repository_(?:manifest_)?validator|validate-runtime-surface-contract\.mjs/,
    `${relativePath} must remain process-independent and leave repository validation to Node tests`,
  );
}

expectFailure(
  "malformed JSON is rejected",
  () => parseManifestText('{"schema_version":'),
  /malformed manifest JSON/,
);

{
  const manifest = cloneManifest();
  manifest.artifact_bundle.private_contract_sha256 = "0".repeat(64);
  expectFailure(
    "artifact hash mismatches are rejected",
    () => validateArtifactBundle(manifest, { repoRoot }),
    /private contract SHA-256 mismatch/,
  );
}

{
  const digest = JSON.parse(readFileSync(digestPath, "utf8"));
  digest.artifacts[0].sha256 = "0".repeat(64);
  expectFailure(
    "reviewed artifact digest mismatches are rejected without commit metadata",
    () => validateArtifactDigest(digest, { repoRoot }),
    /artifact digest SHA-256 mismatch for .*private-contract\.md/,
  );
}

{
  const manifest = cloneManifest();
  manifest.source_facts.push(structuredClone(manifest.source_facts[0]));
  expectFailure(
    "duplicate inventory ids are rejected",
    () => validateCandidate(manifest),
    /source_facts contains duplicate id/,
  );
}

{
  const manifest = cloneManifest();
  manifest.source_facts[0].pop();
  expectFailure(
    "rows must match declared column widths",
    () => validateCandidate(manifest),
    /source_facts row 0 has width/,
  );
}

{
  const manifest = cloneManifest();
  const cancel = manifest.thread_commands.find((row) => row[0] === "CancelOperation");
  cancel[2] = "UnknownCommandTarget";
  expectFailure(
    "command targets must be closed",
    () => validateCandidate(manifest),
    /CancelOperation has unknown target/,
  );
}

{
  const manifest = cloneManifest();
  const resume = manifest.thread_commands.find((row) => row[0] === "ResumeOperation");
  resume[9] = [];
  expectFailure(
    "mutation commands must retain required acknowledgements",
    () => validateCandidate(manifest),
    /ResumeOperation has no required acknowledgements/,
  );
}

{
  const manifest = cloneManifest();
  manifest.task_status_transitions[0][1] = "UnknownStatus";
  expectFailure(
    "transition endpoints must belong to a closed state inventory",
    () => validateCandidate(manifest),
    /task_status_transitions has unknown target state UnknownStatus/,
  );
}

{
  const manifest = cloneManifest();
  manifest.phase_0a_manifest_invariants[0] = "placeholder invariant text";
  expectFailure(
    "the exact reviewed invariant registry is closed",
    () => validateCandidate(manifest),
    /unknown phase_0a_manifest_invariant: placeholder invariant text/,
  );
}

for (const table of ["task_status_transitions", "subagent_status_transitions"]) {
  const manifest = cloneManifest();
  manifest[table].push(["Blocked", "Running"]);
  expectFailure(
    `${table} keeps Blocked absorbing`,
    () => validateCandidate(manifest),
    new RegExp(`${table} allows terminal source Blocked to transition`),
  );
}

{
  const manifest = cloneManifest();
  manifest.operation_terminal_mapping[0][0] = "Completed(Failed)";
  expectFailure(
    "impossible completed-failed terminal sources are rejected",
    () => validateCandidate(manifest),
    /operation terminal mapping contains impossible source Completed\(Failed\)/,
  );
}

{
  const manifest = cloneManifest();
  manifest.closed_inventory.surface_commit_batch_limits.canonical_encoded_byte_limit = 16_777_216;
  expectFailure(
    "the reviewed surface batch byte limit cannot be weakened",
    () => validateCandidate(manifest),
    /surface batch canonical byte limit must be 8388608/,
  );
}

{
  const manifest = cloneManifest();
  manifest.operation_transitions[0][2] = "";
  expectFailure(
    "operation transition triggers are required",
    () => validateCandidate(manifest),
    /operation_transitions row 0 has no trigger/,
  );
}

{
  const manifest = cloneManifest();
  const permissionRoute = manifest.jsonl_routing_matrix.find(
    (row) => row[0] === "permission/respond",
  );
  permissionRoute[1] = "DirectThreadResponder";
  expectFailure(
    "JSONL permission ownership remains on the opaque router",
    () => validateCandidate(manifest),
    /permission\/respond must be owned by OpaquePermissionRouter/,
  );
}

{
  const manifest = cloneManifest();
  manifest.acp_projection_matrix[0][1] = "UnknownAcpDisposition";
  expectFailure(
    "ACP projection dispositions are closed",
    () => validateCandidate(manifest),
    /unknown ACP projection disposition UnknownAcpDisposition/,
  );
}

{
  const manifest = cloneManifest();
  manifest.thread_commands[0][3][0] = "UnknownCapability";
  expectFailure(
    "command capabilities are closed",
    () => validateCandidate(manifest),
    /ReserveOperation has unknown capability UnknownCapability/,
  );
}

{
  const manifest = cloneManifest();
  manifest.thread_commands[0][12][0] = "UnknownCommandError";
  expectFailure(
    "command errors are closed",
    () => validateCandidate(manifest),
    /ReserveOperation has unknown command error UnknownCommandError/,
  );
}

expectReviewedDrift("ACP projection row identities are exact", (manifest) => {
  manifest.acp_projection_matrix[0][0] = "Invented.Fact";
});

expectReviewedDrift("operation edges and triggers are exact", (manifest) => {
  manifest.operation_transitions[0][1] = "Suspended";
  manifest.operation_transitions[0][2] = "Invented.OperationTrigger";
});

expectReviewedDrift("operation terminal dispositions are exact", (manifest) => {
  manifest.operation_terminal_mapping[0][1] = "InventedDisposition";
});

expectReviewedDrift("released JSONL request spellings are exact", (manifest) => {
  manifest.jsonl_request_inventory[0][0] = "invented/request";
});

expectReviewedDrift("released JSONL event spellings are exact", (manifest) => {
  manifest.jsonl_event_inventory[0][0] = "invented_event";
});

expectReviewedDrift("history wire statuses are exact", (manifest) => {
  manifest.history_statuses[0][1] = "invented_status";
});

expectReviewedDrift("operation invariant strings are exact", (manifest) => {
  manifest.operation_generation_invariants[0] = "placeholder";
});

expectReviewedDrift("Goal invariant strings are exact", (manifest) => {
  manifest.goal_generation_identity_contract.invariants[0] = "placeholder";
});

expectReviewedDrift("history invariant strings are exact", (manifest) => {
  manifest.history_contract_invariants[0] = "placeholder";
});

expectReviewedDrift("repair invariant strings are exact", (manifest) => {
  manifest.deferred_state_nonempty_invariants[0] = "placeholder";
});

expectReviewedDrift("command targets cannot authorize themselves", (manifest) => {
  manifest.closed_inventory.command_targets.push("InventedCommandTarget");
  manifest.thread_commands[0][2] = "InventedCommandTarget";
});

expectReviewedDrift("source scopes cannot authorize themselves", (manifest) => {
  manifest.closed_inventory.source_scopes.push("InventedSourceScope");
  manifest.source_facts[0][5] = "InventedSourceScope";
});

expectReviewedDrift("acknowledgement forms cannot authorize themselves", (manifest) => {
  manifest.closed_inventory.acknowledgement_forms.push("InventedAcknowledgement");
  manifest.thread_commands[0][9].push("InventedAcknowledgement");
});

expectReviewedDrift("deferred values cannot authorize themselves", (manifest) => {
  manifest.closed_inventory.deferred_command_values.push("InventedDeferredValue");
  manifest.thread_commands[0][10].push("InventedDeferredValue");
});

expectReviewedDrift("source ACP dispositions cannot authorize themselves", (manifest) => {
  manifest.adapter_dispositions.acp.push("InventedSourceAcpDisposition");
  manifest.source_facts[0][10] = "InventedSourceAcpDisposition";
});

{
  const manifest = cloneManifest();
  manifest.test_vector_generators[0].source = "missing_inventory";
  expectFailure(
    "test generator sources must resolve",
    () => validateCandidate(manifest),
    /test generator legacy_event_inventory references missing source/,
  );
}

{
  const manifest = cloneManifest();
  manifest.source_facts.pop();
  expectFailure(
    "runtime facts must match EventType",
    () => validateCurrentInventories(manifest, { repoRoot }),
    /source_facts does not match current EventType/,
  );
}

{
  const manifest = cloneManifest();
  manifest.closed_inventory.current_tui_user_actions.pop();
  expectFailure(
    "TUI actions must match UserAction",
    () => validateCurrentInventories(manifest, { repoRoot }),
    /current_tui_user_actions does not match current UserAction/,
  );
}

{
  const manifest = cloneManifest();
  const sessionActions = new Set([
    "ForkCurrentSession",
    "RenameCurrentSession",
    "ResumeSavedSession",
    "ForkSavedSession",
    "RenameSavedSession",
    "ArchiveSavedSession",
    "UnarchiveSavedSession",
    "DeleteSavedSession",
  ]);
  manifest.closed_inventory.current_tui_user_actions =
    manifest.closed_inventory.current_tui_user_actions.filter(
      (action) => !sessionActions.has(action),
    );
  expectFailure(
    "inventory drift lists all eight missing current session actions",
    () => validateCurrentInventories(manifest, { repoRoot }),
    /missing: ForkCurrentSession, RenameCurrentSession, ResumeSavedSession, ForkSavedSession, RenameSavedSession, ArchiveSavedSession, UnarchiveSavedSession, DeleteSavedSession/,
  );
}

{
  const manifest = cloneManifest();
  manifest.tui_entrypoints.pop();
  expectFailure(
    "mutation-capable TUI entrypoints are exact",
    () => validateCurrentInventories(manifest, { repoRoot }),
    /tui_entrypoints does not match the baseline inventory/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/slash_command_actions.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const sourceWithCrLf = source.replace(/\r?\n/g, "\r\n");
  const appPath = "crates/deepanvil-tui/src/app.rs";
  const appWithCrLf = readFileSync(path.join(repoRoot, appPath), "utf8").replace(
    /\r?\n/g,
    "\r\n",
  );
  assert.doesNotThrow(
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([
          [relativePath, `// inserted without changing an entrypoint\r\n${sourceWithCrLf}`],
          [appPath, appWithCrLf],
        ]),
      }),
    "entrypoint validation ignores checkout line endings when a reviewed line drifts",
  );
}

{
  // A Windows checkout turns every line ending into CRLF, including the ones
  // that end a comment inside a hashed function.
  const sourceOverrides = new Map();
  const visit = (directory) => {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      const absolute = path.join(directory, entry.name);
      if (entry.isDirectory()) visit(absolute);
      else if (entry.isFile() && entry.name.endsWith(".rs")) {
        sourceOverrides.set(
          path.relative(repoRoot, absolute).split(path.sep).join("/"),
          readFileSync(absolute, "utf8").replace(/\r?\n/g, "\r\n"),
        );
      }
    }
  };
  visit(path.join(repoRoot, "crates/deepanvil-tui/src"));
  assert.doesNotThrow(
    () => validateCurrentInventories(cloneManifest(), { repoRoot, sourceOverrides }),
    "reviewed TUI function hashes ignore a CRLF checkout of every TUI source",
  );
}

{
  const manifest = cloneManifest();
  manifest.tui_entrypoints[0][1] = ["README.md:1"];
  expectFailure(
    "TUI entrypoint sources must stay under the TUI source root",
    () => validateCurrentInventories(manifest, { repoRoot }),
    /outside crates\/deepanvil-tui\/src/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_controller.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const goalActionCalls = source.match(/\bhandle_hosted_goal_action\s*\(/g) ?? [];
  assert.equal(
    goalActionCalls.length,
    6,
    "goal callback mutation fixture must find all six production dispatch calls",
  );
  const withoutGoalActionDispatch = source.replace(
    /\bhandle_hosted_goal_action\s*\(/g,
    "removed_hosted_goal_action_dispatch(",
  );
  assert.match(
    withoutGoalActionDispatch,
    /handle_hosted_goal_action/,
    "goal callback mutation fixture must preserve the import",
  );
  expectFailure(
    "goal callback validation rejects removed production dispatch even when the import remains",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutGoalActionDispatch]]),
      }),
    /goal_callbacks source does not contain its reviewed entrypoint anchor: crates\/deepanvil-tui\/src\/hosted_controller\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_goal.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const withoutGoalActionOwner = source.replace(
    /pub\(crate\)\s+fn\s+handle_hosted_goal_action\s*\(/,
    "pub(crate) fn removed_hosted_goal_action_owner(",
  );
  assert.notEqual(
    withoutGoalActionOwner,
    source,
    "goal owner mutation fixture must remove the production owner definition",
  );
  assert.match(
    withoutGoalActionOwner,
    /\bhandle_hosted_goal_action\s*\(/,
    "goal owner mutation fixture must preserve a call to the removed owner",
  );
  expectFailure(
    "goal callback validation rejects a removed production owner even when calls remain",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutGoalActionOwner]]),
      }),
    /goal_callbacks source does not contain its reviewed entrypoint anchor: crates\/deepanvil-tui\/src\/hosted_goal\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_controller.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const sessionActionCalls = source.match(/\bhandle_hosted_session_action\s*\(/g) ?? [];
  assert.equal(
    sessionActionCalls.length,
    9,
    "session transition mutation fixture must find all nine production dispatch calls",
  );
  const withoutSessionActionDispatch = source.replace(
    /\bhandle_hosted_session_action\s*\(/g,
    "removed_hosted_session_action_dispatch(",
  );
  assert.match(
    withoutSessionActionDispatch,
    /handle_hosted_session_action/,
    "session transition mutation fixture must preserve the import",
  );
  expectFailure(
    "session transition validation rejects removed production dispatch even when the import remains",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutSessionActionDispatch]]),
      }),
    /session_picker_transition source does not contain its reviewed entrypoint anchor: crates\/deepanvil-tui\/src\/hosted_controller\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_session_lifecycle.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const withoutSessionActionOwner = source.replace(
    /pub\(crate\)\s+fn\s+handle_hosted_session_action\s*\(/,
    "pub(crate) fn removed_hosted_session_action_owner(",
  );
  assert.notEqual(
    withoutSessionActionOwner,
    source,
    "session owner mutation fixture must remove the production owner definition",
  );
  assert.match(
    withoutSessionActionOwner,
    /\bhandle_hosted_session_action\s*\(/,
    "session owner mutation fixture must preserve a call to the removed owner",
  );
  expectFailure(
    "session transition validation rejects a removed production owner even when calls remain",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutSessionActionOwner]]),
      }),
    /session_picker_transition source does not contain its reviewed entrypoint anchor: crates\/deepanvil-tui\/src\/hosted_session_lifecycle\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/app.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const productionCaller =
    /TuiAgentRuntime::spawn_hosted\(\s*action_rx,\s*event_tx\.clone\(\),\s*MAX_SUPERVISED_TUI_TASKS,\s*agent_controller,\s*move \|agent_controller, command_rx, host\| \{\s*hosted_tui_controller_loop\s*\(/;
  const withoutProductionCaller = source.replace(productionCaller, (matched) =>
    matched.replace("hosted_tui_controller_loop(", "removed_hosted_tui_controller_loop("),
  );
  assert.notEqual(
    withoutProductionCaller,
    source,
    "controller caller fixture must remove the production controller call",
  );
  assert.match(
    withoutProductionCaller,
    /\bhosted_tui_controller_loop\s*\(/,
    "controller caller fixture must preserve test-harness calls",
  );
  expectFailure(
    "session transition validation rejects a removed production controller caller while tests remain",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutProductionCaller]]),
      }),
    /session_picker_transition source does not contain its reviewed entrypoint anchor: crates\/deepanvil-tui\/src\/app\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_controller.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [actionId, pattern, replacement] of [
    [
      "StartSideConversation",
      /\bHostedSideAction::Start\s*\{\s*prompt\s*\}/,
      "HostedSideAction::RemovedStart { prompt }",
    ],
    ["ToggleSideConversation", /\bHostedSideAction::Toggle\b/, "HostedSideAction::RemovedToggle"],
    ["CloseSideConversation", /\bHostedSideAction::Close\b/, "HostedSideAction::RemovedClose"],
  ]) {
    const withoutDispatch = source.replace(pattern, replacement);
    assert.notEqual(
      withoutDispatch,
      source,
      `${actionId} mutation fixture must remove its production dispatch`,
    );
    assert.match(
      withoutDispatch,
      /handle_hosted_side_action/,
      `${actionId} mutation fixture must preserve the owner import`,
    );
    expectFailure(
      `${actionId} validation rejects removed production dispatch while the import remains`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: new Map([[relativePath, withoutDispatch]]),
        }),
      new RegExp(
        `${actionId} source does not contain its reviewed action anchor: crates\\/deepanvil-tui\\/src\\/hosted_controller\\.rs`,
      ),
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_side.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [actionId, variant, pattern, replacement] of [
    [
      "StartSideConversation",
      "Start",
      /\bHostedSideAction::Start\s*\{\s*prompt\s*\}\s*=>/,
      "HostedSideAction::RemovedStart { prompt } =>",
    ],
    [
      "ToggleSideConversation",
      "Toggle",
      /\bHostedSideAction::Toggle\s*=>/,
      "HostedSideAction::RemovedToggle =>",
    ],
    [
      "CloseSideConversation",
      "Close",
      /\bHostedSideAction::Close\s*=>/,
      "HostedSideAction::RemovedClose =>",
    ],
  ]) {
    const withoutOwnerBranch = source.replace(pattern, replacement);
    assert.notEqual(
      withoutOwnerBranch,
      source,
      `${actionId} mutation fixture must remove its production owner branch`,
    );
    assert.match(
      withoutOwnerBranch,
      new RegExp(`\\b${variant}\\b`),
      `${actionId} mutation fixture must preserve its enum or test reference`,
    );
    expectFailure(
      `${actionId} validation rejects removed production owner while other references remain`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: new Map([[relativePath, withoutOwnerBranch]]),
        }),
      new RegExp(
        `${actionId} source does not contain its reviewed action anchor: crates\\/deepanvil-tui\\/src\\/hosted_side\\.rs`,
      ),
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_controller.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [actionId, pattern, replacement] of [
    [
      "Remember",
      /\bHostedContextAction::Remember\s*\{\s*scope\s*,\s*note\s*\}/,
      "HostedContextAction::RemovedRemember { scope, note }",
    ],
    ["Compact", /\bHostedContextAction::Compact\b/, "HostedContextAction::RemovedCompact"],
    ["Backtrack", /\bHostedContextAction::Backtrack\b/, "HostedContextAction::RemovedBacktrack"],
  ]) {
    const withoutDispatch = source.replace(pattern, replacement);
    assert.notEqual(
      withoutDispatch,
      source,
      `${actionId} mutation fixture must remove its production dispatch`,
    );
    assert.match(
      withoutDispatch,
      /handle_hosted_context_action/,
      `${actionId} mutation fixture must preserve the owner import`,
    );
    expectFailure(
      `${actionId} validation rejects removed production dispatch while the import remains`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: new Map([[relativePath, withoutDispatch]]),
        }),
      new RegExp(
        `${actionId} source does not contain its reviewed action anchor: crates\\/deepanvil-tui\\/src\\/hosted_controller\\.rs`,
      ),
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_context.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [actionId, variant, pattern, replacement] of [
    [
      "Remember",
      "Remember",
      /\bHostedContextAction::Remember\s*\{\s*scope\s*,\s*note\s*\}\s*=>/,
      "HostedContextAction::RemovedRemember { scope, note } =>",
    ],
    [
      "Compact",
      "Compact",
      /\bHostedContextAction::Compact\s*=>/,
      "HostedContextAction::RemovedCompact =>",
    ],
    [
      "Backtrack",
      "Backtrack",
      /\bHostedContextAction::Backtrack\s*=>/,
      "HostedContextAction::RemovedBacktrack =>",
    ],
  ]) {
    const withoutOwnerBranch = source.replace(pattern, replacement);
    assert.notEqual(
      withoutOwnerBranch,
      source,
      `${actionId} mutation fixture must remove its production owner branch`,
    );
    assert.match(
      withoutOwnerBranch,
      new RegExp(`\\b${variant}\\b`),
      `${actionId} mutation fixture must preserve its enum or test reference`,
    );
    expectFailure(
      `${actionId} validation rejects removed production owner while other references remain`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: new Map([[relativePath, withoutOwnerBranch]]),
        }),
      new RegExp(
        `${actionId} source does not contain its reviewed action anchor: crates\\/deepanvil-tui\\/src\\/hosted_context\\.rs`,
      ),
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_controller.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const withoutDispatch = source.replace(
    /\bHostedWorkflowAction::Run\s*\{\s*name\s*,\s*args\s*\}/,
    "HostedWorkflowAction::RemovedRun { name, args }",
  );
  assert.notEqual(withoutDispatch, source, "RunWorkflow fixture must remove its production dispatch");
  assert.match(
    withoutDispatch,
    /handle_hosted_workflow_action/,
    "RunWorkflow fixture must preserve the owner import",
  );
  expectFailure(
    "RunWorkflow validation rejects removed production dispatch while the import remains",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutDispatch]]),
      }),
    /RunWorkflow source does not contain its reviewed action anchor: crates\/deepanvil-tui\/src\/hosted_controller\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_workflow.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const withoutOwnerBranch = source.replace(
    /\bHostedWorkflowAction::Run\s*\{\s*name\s*,\s*args\s*\}\s*=>/,
    "HostedWorkflowAction::RemovedRun { name, args } =>",
  );
  assert.notEqual(
    withoutOwnerBranch,
    source,
    "RunWorkflow fixture must remove its production owner branch",
  );
  assert.match(
    withoutOwnerBranch,
    /\bRun\b/,
    "RunWorkflow fixture must preserve an enum or test reference",
  );
  expectFailure(
    "RunWorkflow validation rejects removed production owner while other references remain",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutOwnerBranch]]),
      }),
    /RunWorkflow source does not contain its reviewed action anchor: crates\/deepanvil-tui\/src\/hosted_workflow\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_controller.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [actionId, pattern, replacement] of [
    [
      "ResumeOperation",
      /\bHostedOperationAction::Resume\s*\{\s*operation_id\s*\}/,
      "HostedOperationAction::RemovedResume { operation_id }",
    ],
    [
      "CancelOperation",
      /\bHostedOperationAction::Cancel\s*\{\s*operation_id\s*\}/,
      "HostedOperationAction::RemovedCancel { operation_id }",
    ],
  ]) {
    const withoutDispatch = source.replace(pattern, replacement);
    assert.notEqual(
      withoutDispatch,
      source,
      `${actionId} fixture must remove its production dispatch`,
    );
    assert.match(
      withoutDispatch,
      /handle_hosted_operation_action/,
      `${actionId} fixture must preserve the owner import`,
    );
    expectFailure(
      `${actionId} validation rejects removed production dispatch while the import remains`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: new Map([[relativePath, withoutDispatch]]),
        }),
      new RegExp(
        `${actionId} source does not contain its reviewed action anchor: crates\\/deepanvil-tui\\/src\\/hosted_controller\\.rs`,
      ),
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_operation.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [actionId, variant, pattern, replacement] of [
    [
      "ResumeOperation",
      "Resume",
      /\bHostedOperationAction::Resume\s*\{\s*operation_id\s*\}\s*=>/,
      "HostedOperationAction::RemovedResume { operation_id } =>",
    ],
    [
      "CancelOperation",
      "Cancel",
      /\bHostedOperationAction::Cancel\s*\{\s*operation_id\s*\}\s*=>/,
      "HostedOperationAction::RemovedCancel { operation_id } =>",
    ],
  ]) {
    const withoutOwnerBranch = source.replace(pattern, replacement);
    assert.notEqual(
      withoutOwnerBranch,
      source,
      `${actionId} fixture must remove its production owner branch`,
    );
    assert.match(
      withoutOwnerBranch,
      new RegExp(`HostedOperationAction::${variant}`),
      `${actionId} fixture must preserve its enum or test reference`,
    );
    expectFailure(
      `${actionId} validation rejects removed production owner while other references remain`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: new Map([[relativePath, withoutOwnerBranch]]),
        }),
      new RegExp(
        `${actionId} source does not contain its reviewed action anchor: crates\\/deepanvil-tui\\/src\\/hosted_operation\\.rs`,
      ),
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_controller.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const withoutDispatch = source.replace(
    /\bHostedPlanAction::ImplementApproved\s*\{\s*prompt\s*,\s*approval_mode\s*,?\s*\}/,
    "HostedPlanAction::RemovedImplementApproved { prompt, approval_mode }",
  );
  assert.notEqual(
    withoutDispatch,
    source,
    "ImplementApprovedPlan fixture must remove its production dispatch",
  );
  assert.match(
    withoutDispatch,
    /handle_hosted_plan_action/,
    "ImplementApprovedPlan fixture must preserve the owner import",
  );
  expectFailure(
    "ImplementApprovedPlan validation rejects removed dispatch while the import remains",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutDispatch]]),
      }),
    /ImplementApprovedPlan source does not contain its reviewed action anchor: crates\/deepanvil-tui\/src\/hosted_controller\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_plan.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const withoutOwnerBranch = source.replace(
    /\bHostedPlanAction::ImplementApproved\s*\{\s*prompt\s*,\s*approval_mode\s*,?\s*\}\s*=>/,
    "HostedPlanAction::RemovedImplementApproved { prompt, approval_mode } =>",
  );
  assert.notEqual(
    withoutOwnerBranch,
    source,
    "ImplementApprovedPlan fixture must remove its production owner branch",
  );
  assert.match(
    withoutOwnerBranch,
    /HostedPlanAction::ImplementApproved/,
    "ImplementApprovedPlan fixture must preserve its enum or test reference",
  );
  expectFailure(
    "ImplementApprovedPlan validation rejects removed owner while other references remain",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutOwnerBranch]]),
      }),
    /ImplementApprovedPlan source does not contain its reviewed action anchor: crates\/deepanvil-tui\/src\/hosted_plan\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/hosted_controller.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [actionId, pattern, replacement] of [
    [
      "ResolveBackgroundApproval",
      /\bHostedTaskAction::ResolveBackgroundApproval\s*\{\s*id\s*,\s*approved\s*,\s*confirmed_mcp_definition_digest\s*,\s*kept_rule\s*,\s*by_the_mode\s*,?\s*\}/,
      "HostedTaskAction::RemovedResolveBackgroundApproval { id, approved, confirmed_mcp_definition_digest, kept_rule, by_the_mode }",
    ],
    [
      "StopTask",
      /\bHostedTaskAction::Stop\s*\{\s*task_id\s*\}/,
      "HostedTaskAction::RemovedStop { task_id }",
    ],
    [
      "ForegroundTask",
      /\bHostedTaskAction::Foreground\s*\{\s*task_id\s*\}/,
      "HostedTaskAction::RemovedForeground { task_id }",
    ],
  ]) {
    const withoutDispatch = source.replace(pattern, replacement);
    assert.notEqual(
      withoutDispatch,
      source,
      `${actionId} fixture must remove its production dispatch`,
    );
    assert.match(
      withoutDispatch,
      /handle_hosted_task_action/,
      `${actionId} fixture must preserve the owner import`,
    );
    expectFailure(
      `${actionId} validation rejects removed production dispatch while the import remains`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: new Map([[relativePath, withoutDispatch]]),
        }),
      new RegExp(
        `${actionId} source does not contain its reviewed action anchor: crates\\/deepanvil-tui\\/src\\/hosted_controller\\.rs`,
      ),
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/background_tasks.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [actionId, variant, pattern, replacement] of [
    [
      "ResolveBackgroundApproval",
      "ResolveBackgroundApproval",
      /\bHostedTaskAction::ResolveBackgroundApproval\s*\{\s*id\s*,\s*approved\s*,\s*confirmed_mcp_definition_digest\s*,\s*kept_rule\s*,\s*by_the_mode\s*,?\s*\}\s*=>/,
      "HostedTaskAction::RemovedResolveBackgroundApproval { id, approved, confirmed_mcp_definition_digest, kept_rule, by_the_mode } =>",
    ],
    [
      "StopTask",
      "Stop",
      /\bHostedTaskAction::Stop\s*\{\s*task_id\s*\}\s*=>/,
      "HostedTaskAction::RemovedStop { task_id } =>",
    ],
    [
      "ForegroundTask",
      "Foreground",
      /\bHostedTaskAction::Foreground\s*\{\s*task_id\s*\}\s*=>/,
      "HostedTaskAction::RemovedForeground { task_id } =>",
    ],
  ]) {
    const withoutOwnerBranch = source.replace(pattern, replacement);
    assert.notEqual(
      withoutOwnerBranch,
      source,
      `${actionId} fixture must remove its production owner branch`,
    );
    assert.match(
      withoutOwnerBranch,
      new RegExp(`HostedTaskAction::${variant}`),
      `${actionId} fixture must preserve its enum or test reference`,
    );
    expectFailure(
      `${actionId} validation rejects removed production owner while other references remain`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: new Map([[relativePath, withoutOwnerBranch]]),
        }),
      new RegExp(
        `${actionId} source does not contain its reviewed action anchor: crates\\/deepanvil-tui\\/src\\/background_tasks\\.rs`,
      ),
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/idle_submit_actions.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const pattern =
    /\blet\s+_\s*=\s*action_tx\.send\(UserAction::RespondToInteraction\s*\{\s*key\s*,\s*response\s*\}\);/;
  const withoutPendingInputDispatch = source.replace(
    pattern,
    "let _ = action_tx.send(UserAction::RemovedRespondToInteraction { key, response });",
  );
  assert.notEqual(
    withoutPendingInputDispatch,
    source,
    "RespondToInteraction fixture must remove its pending-input production dispatch",
  );
  assert.match(
    withoutPendingInputDispatch,
    /RespondToInteraction/,
    "RespondToInteraction fixture must preserve its tests and other references",
  );
  expectFailure(
    "RespondToInteraction validation rejects removed pending-input dispatch while tests remain",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutPendingInputDispatch]]),
      }),
    /RespondToInteraction source does not contain its reviewed action anchor: crates\/deepanvil-tui\/src\/idle_submit_actions\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/action_dispatcher.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const pattern =
    /\bUserAction::RespondToInteraction\s*\{\s*key\s*,\s*response\s*\}\s*=>/;
  const withoutPrioritizedOwner = source.replace(
    pattern,
    "UserAction::RemovedRespondToInteraction { key, response } =>",
  );
  assert.notEqual(
    withoutPrioritizedOwner,
    source,
    "RespondToInteraction fixture must remove its prioritized owner branch",
  );
  assert.match(
    withoutPrioritizedOwner,
    /RespondToInteraction/,
    "RespondToInteraction fixture must preserve its tests and other references",
  );
  expectFailure(
    "RespondToInteraction validation rejects removed prioritized owner while tests remain",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutPrioritizedOwner]]),
      }),
    /RespondToInteraction source does not contain its reviewed action anchor: crates\/deepanvil-tui\/src\/action_dispatcher\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/renderer_interaction_acks.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const pattern = /use\s+crate::runtime_event_actions::handle_interaction_response_ack;/;
  const withoutInteractionAckDrain = source.replace(
    pattern,
    "use crate::runtime_event_actions::removed_interaction_response_ack;",
  );
  assert.notEqual(
    withoutInteractionAckDrain,
    source,
    "RespondToInteraction fixture must remove its production acknowledgement drain",
  );
  assert.match(
    withoutInteractionAckDrain,
    /handle_interaction_response_ack\(acknowledgement,\s*state,\s*textarea,\s*vim_state,\s*theme\);/,
    "RespondToInteraction fixture must preserve its masking production reducer call",
  );
  expectFailure(
    "RespondToInteraction validation rejects removed acknowledgement drain while tests remain",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: new Map([[relativePath, withoutInteractionAckDrain]]),
      }),
    /RespondToInteraction source does not contain its reviewed action anchor: crates\/deepanvil-tui\/src\/renderer_interaction_acks\.rs/,
  );
}

{
  const manifest = cloneManifest();
  const appPath = path.join(repoRoot, "crates/deepanvil-tui/src/app.rs");
  const syntheticApp = `${readFileSync(appPath, "utf8")}\n\
fn synthetic_surface_mutation(runtime_thread: &RuntimeThreadHandle) {\n\
    let _ = runtime_thread.mutate(RuntimeThreadMutation::SetModel(None));\n\
}\n`;
  expectFailure(
    "unlisted mutation-capable TUI call sites are rejected",
    () =>
      validateCurrentInventories(manifest, {
        repoRoot,
        sourceOverrides: new Map([["crates/deepanvil-tui/src/app.rs", syntheticApp]]),
      }),
    /unlisted mutation-capable TUI entrypoint synthetic_surface_mutation/,
  );
}

for (const [label, functionName, body] of [
  [
    "UFCS RuntimeThreadHandle::mutate is detected",
    "synthetic_ufcs_mutate",
    "RuntimeThreadHandle::mutate(runtime_thread, RuntimeThreadMutation::SetModel(None));",
  ],
  ["RuntimeThreadHandle::start_turn is detected", "synthetic_start_turn", "thread.start_turn(request, sink);"],
  [
    "RuntimeThreadHandle::start_turn_with_config is detected",
    "synthetic_start_turn_with_config",
    "thread.start_turn_with_config(request, sink, config);",
  ],
  ["runtime thread shutdown is detected", "synthetic_thread_shutdown", "runtime_thread.shutdown();"],
  ["RuntimeHost::shutdown UFCS is detected", "synthetic_host_shutdown", "RuntimeHost::shutdown(host);"],
  ["workflow launch is detected", "synthetic_launch_workflow", "runtime_thread.launch_workflow(request);"],
  [
    "backtrack mutation is detected",
    "synthetic_backtrack",
    "RuntimeThreadHandle::backtrack_last_user(runtime_thread);",
  ],
  ["host thread creation is detected", "synthetic_start_thread", "host.start_thread_with_request(request);"],
]) {
  expectUnlistedRuntimeMutation(label, functionName, body);
}

for (const [label, source] of [
  [
    "type aliases cannot evade associated shutdown detection",
    `type RuntimeAlias = RuntimeThreadHandle;
fn synthetic_type_alias_shutdown() { RuntimeAlias::shutdown(runtime_thread); }`,
  ],
  [
    "import aliases cannot evade associated shutdown detection",
    `use deepanvil_runtime::RuntimeThreadHandle as RuntimeAlias;
fn synthetic_import_alias_shutdown() { RuntimeAlias::shutdown(runtime_thread); }`,
  ],
  [
    "associated function items cannot evade shutdown detection",
    `fn synthetic_function_item_shutdown() { let stop = RuntimeThreadHandle::shutdown; stop(runtime_thread); }`,
  ],
  [
    "qualified associated function items cannot evade shutdown detection",
    `fn synthetic_qualified_function_item_shutdown() { let stop = <RuntimeThreadHandle>::shutdown; stop(runtime_thread); }`,
  ],
  [
    "trait-qualified associated function items cannot evade shutdown detection",
    `fn synthetic_trait_qualified_function_item_shutdown() { let stop = <RuntimeThreadHandle as RuntimeThreadOps>::shutdown; stop(runtime_thread); }`,
  ],
  [
    "multiline associated function paths cannot evade shutdown detection",
    `fn synthetic_multiline_associated_shutdown() {
  <deepanvil_runtime::
    RuntimeThreadHandle>::
    shutdown(runtime_thread);
}`,
  ],
]) {
  expectFailure(
    label,
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: appSourceOverride(source),
      }),
    /unlisted mutation-capable TUI entrypoint synthetic_/,
  );
}

for (const [label, source] of [
  [
    "same-line import aliases cannot suppress associated scanning",
    `use deepanvil_runtime::RuntimeThreadHandle as RuntimeAlias; fn synthetic_same_line_alias() { RuntimeAlias::shutdown(runtime_thread); }`,
  ],
  [
    "same-line imports cannot suppress direct associated items",
    `use std::sync::Arc; fn synthetic_same_line_direct() { let stop = RuntimeThreadHandle::shutdown; stop(runtime_thread); }`,
  ],
  [
    "multiline use groups mask only the declaration span",
    `use std::{
  collections::HashMap,
  sync::Arc,
}; fn synthetic_multiline_use_group() { let stop = RuntimeThreadHandle::shutdown; stop(runtime_thread); }`,
  ],
  [
    "masked comments and strings do not extend use declaration spans",
    `use std::sync::Arc; /* use bogus::RuntimeThreadHandle; */ fn synthetic_use_comment_edge() { let text = "use bogus::RuntimeThreadHandle;"; let stop = RuntimeThreadHandle::shutdown; stop(runtime_thread); }`,
  ],
]) {
  expectFailure(
    label,
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: appSourceOverride(source),
      }),
    /unlisted mutation-capable TUI entrypoint synthetic_/,
  );
}

expectFailure(
  "raw use identifiers cannot be mistaken for use declarations",
  () =>
    validateCurrentInventories(cloneManifest(), {
      repoRoot,
      sourceOverrides: appSourceOverride(
        `fn probe_raw_use() { let r#use = RuntimeThreadHandle::shutdown; r#use(runtime_thread); }`,
      ),
    }),
  /unlisted mutation-capable TUI entrypoint probe_raw_use/,
);

for (const [label, source] of [
  [
    "comments and whitespace before true use items preserve later tokens",
    `pub /* visibility comment */ use std::sync::Arc; fn synthetic_commented_true_use() { let stop = RuntimeThreadHandle::shutdown; stop(runtime_thread); }`,
  ],
  [
    "other raw identifiers remain visible to associated scanning",
    `fn synthetic_other_raw_identifier() { let r#user = RuntimeThreadHandle::shutdown; r#user(runtime_thread); }`,
  ],
]) {
  expectFailure(
    label,
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: appSourceOverride(source),
      }),
    /unlisted mutation-capable TUI entrypoint synthetic_/,
  );
}

for (const [label, functionName, item] of [
  ["policy function items cannot evade detection", "synthetic_policy_function_item", "folder_trust::set_trust"],
  ["memory function items cannot evade detection", "synthetic_memory_function_item", "deepanvil_runtime::memory::remember_user"],
  ["credential function items cannot evade detection", "synthetic_credential_function_item", "crate::save_api_key"],
  ["Goal helper function items cannot evade detection", "synthetic_goal_helper_function_item", "crate::update_goal_status_for_session"],
  ["catalog function items cannot evade detection", "synthetic_catalog_function_item", "deepanvil_mcp::initialize_registry"],
  ["MCP reconnect function items cannot evade detection", "synthetic_mcp_reconnect_function_item", "deepanvil_mcp::McpRegistry::reconnect_server"],
  ["MCP prompt function items cannot evade detection", "synthetic_mcp_prompt_function_item", "McpRegistry::get_prompt"],
]) {
  expectUnlistedRuntimeMutation(label, functionName, `let authority = ${item};`);
}

expectFailure(
  "unknown generic associated function items fail closed",
  () =>
    validateCurrentInventories(cloneManifest(), {
      repoRoot,
      sourceOverrides: appSourceOverride(
        `fn synthetic_unknown_generic_associated_shutdown<T>(value: T) { let stop = T::shutdown; stop(value); }`,
      ),
    }),
  /unclassified associated TUI function item synthetic_unknown_generic_associated_shutdown/,
);

for (const [label, source] of [
  [
    "free authority function import aliases retain authority",
    `use folder_trust::set_trust as update_trust;
fn synthetic_authority_function_import_alias() { update_trust(&cwd, TrustLevel::Trusted); }`,
  ],
  [
    "qualified UserAction paths retain routing authority",
    `fn synthetic_qualified_user_action() { action_tx.send(crate::protocol::UserAction::Cancel); }`,
  ],
  [
    "UserAction parameters retain routing authority",
    `fn synthetic_user_action_parameter(action_tx: Sender<UserAction>, action: UserAction) { action_tx.send(action); }`,
  ],
  [
    "UserAction type import aliases retain routing authority",
    `use crate::protocol::UserAction as Action;
fn synthetic_user_action_type_alias() { action_tx.send(Action::Cancel); }`,
  ],
  [
    "UserAction variant import aliases retain routing authority",
    `use crate::protocol::UserAction::Cancel as Stop;
fn synthetic_user_action_variant_alias() { action_tx.send(Stop); }`,
  ],
  [
    "UserAction typed locals retain routing authority",
    `fn synthetic_user_action_typed_local() { let action: UserAction = UserAction::Cancel; action_tx.send(action); }`,
  ],
  [
    "UserAction assignment retains routing authority",
    `fn synthetic_user_action_assignment() { let mut action; action = UserAction::Cancel; action_tx.send(action); }`,
  ],
  [
    "UserAction alias chains retain routing authority",
    `fn synthetic_user_action_alias_chain() { let first = UserAction::Cancel; let action = first; action_tx.send(action); }`,
  ],
  [
    "imported authority function items retain authority through rebinding",
    `use folder_trust::set_trust as update_trust;
fn synthetic_authority_function_rebinding() { let apply = update_trust; apply(&cwd, TrustLevel::Trusted); }`,
  ],
]) {
  expectFailure(
    label,
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: appSourceOverride(source),
      }),
    /unlisted mutation-capable TUI entrypoint synthetic_/,
  );
}

expectFailure(
  "unresolved values sent through an action sender fail closed",
  () =>
    validateCurrentInventories(cloneManifest(), {
      repoRoot,
      sourceOverrides: appSourceOverride(
        `fn synthetic_unresolved_user_action_send() { action_tx.send(possibly_action); }`,
      ),
    }),
  /unresolved possible UserAction send synthetic_unresolved_user_action_send/,
);

{
  const relativePath = "crates/deepanvil-tui/src/renderer_event_router.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const withoutOwnerCall = source.replace(
    /\bself\.runtime\.handle\s*\(/,
    "self.removed_runtime.handle(",
  );
  assert.notEqual(
    withoutOwnerCall,
    source,
    "renderer runtime fixture must remove the production event-router delegation",
  );
  assert.match(
    withoutOwnerCall,
    /use\s+crate::renderer_runtime::RendererRuntimeEventOwner;/,
    "renderer runtime fixture must preserve the owner import",
  );
  expectFailure(
    "renderer runtime validation rejects a removed event-router delegation while the owner import remains",
    () =>
      validateCurrentInventories(cloneManifest(), {
        repoRoot,
        sourceOverrides: sourceOverride(relativePath, withoutOwnerCall),
      }),
    /renderer_runtime_events source does not contain its reviewed entrypoint anchor: crates\/deepanvil-tui\/src\/renderer_event_router\.rs/,
  );
}

{
  const relativePath = "crates/deepanvil-tui/src/renderer_runtime.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [label, pattern, replacement, preserved] of [
    [
      "attachment admission",
      /match\s+accept_attached_tui_event\s*\(/,
      "match removed_accept_attached_tui_event(",
      /use crate::attachment_routing::accept_attached_tui_event/,
    ],
    [
      "deferred prompt consumption",
      /self\.pending_initial_prompt\.take\(\)/,
      "self.pending_initial_prompt.removed_take()",
      /pending_initial_prompt/,
    ],
    [
      "general reducer delegation",
      /tui_event\s*=>\s*\{\s*handle_runtime_event\s*\(/,
      "tui_event => { removed_handle_runtime_event(",
      /use crate::runtime_event_actions::handle_runtime_event/,
    ],
  ]) {
    const withoutProductionPath = source.replace(pattern, replacement);
    assert.notEqual(
      withoutProductionPath,
      source,
      `${label} fixture must remove its production path`,
    );
    assert.match(
      withoutProductionPath,
      preserved,
      `${label} fixture must preserve a masking import, field, or test reference`,
    );
    expectFailure(
      `renderer runtime validation rejects removed ${label} while other references remain`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: sourceOverride(relativePath, withoutProductionPath),
        }),
      /renderer_runtime_events source does not contain its reviewed entrypoint anchor: crates\/deepanvil-tui\/src\/renderer_runtime\.rs/,
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/app.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  for (const [label, pattern, replacement, preserved] of [
    [
      "owner construction",
      /RendererRuntimeInboxOwner::new\(pending_event_rx\)/,
      "RemovedRuntimeInboxOwner::new(pending_event_rx)",
      /use\s+crate::renderer_runtime_inbox::RendererRuntimeInboxOwner;/,
    ],
    [
      "mention-inbox-agent shutdown order",
      /finish_tui_run\(\s*renderer_result,\s*\|\|\s*renderer_runtime\.shutdown\(\),\s*\|\|\s*renderer_runtime_inbox\.shutdown\(\),\s*\|\|\s*agent_runtime\.shutdown\(\),\s*\)\?;/,
      "finish_tui_run(renderer_result, || renderer_runtime_inbox.shutdown(), || renderer_runtime.shutdown(), || agent_runtime.shutdown())?;",
      /RendererRuntimeInboxOwner::new\(pending_event_rx\)/,
    ],
  ]) {
    const withoutProductionPath = source.replace(pattern, replacement);
    assert.notEqual(
      withoutProductionPath,
      source,
      `${label} fixture must remove its production app path`,
    );
    assert.match(
      withoutProductionPath,
      preserved,
      `${label} fixture must preserve a masking import, construction, or shutdown call`,
    );
    expectFailure(
      `renderer runtime inbox validation rejects removed ${label} while masking references remain`,
      () =>
        validateCurrentInventories(cloneManifest(), {
          repoRoot,
          sourceOverrides: sourceOverride(relativePath, withoutProductionPath),
        }),
      /renderer_runtime_inbox source does not contain its reviewed entrypoint anchor: crates\/deepanvil-tui\/src\/app\.rs/,
    );
  }
}

{
  const relativePath = "crates/deepanvil-tui/src/renderer_loop.rs";
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const withoutPendingDelegation = source.replace(
