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
