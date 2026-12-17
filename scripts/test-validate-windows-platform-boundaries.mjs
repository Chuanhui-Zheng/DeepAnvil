#!/usr/bin/env node

import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import {
  parseManifestText,
  validateCurrentInventory,
  validateManifest,
  validatePortableTestFixtures,
} from "./validate-windows-platform-boundaries.mjs";

const repoRoot = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "..",
);
const normalizeLineEndings = (source) => source.replace(/\r\n?/g, "\n");
const readNormalizedSource = (relativePath) =>
  normalizeLineEndings(
    readFileSync(path.join(repoRoot, relativePath), "utf8"),
  );
assert.equal(
  normalizeLineEndings("pull_request:\r\n  push:\r\n"),
  "pull_request:\n  push:\n",
  "workflow contracts must be independent of checkout line endings",
);
const manifestPath = path.join(
  repoRoot,
  "docs/superpowers/specs/2026-07-28-native-windows-platform-foundation.manifest.json",
);
const baseline = JSON.parse(readFileSync(manifestPath, "utf8"));
const updaterConsoleControl = baseline.foundation_exceptions.find(
  ([boundaryId]) => boundaryId === "updater-ctrl-c-console-fixture",
);
assert.deepEqual(
  updaterConsoleControl,
  [
    "updater-ctrl-c-console-fixture",
    "crates/deepanvil-runtime/src/update_check.rs",
    "windows_console_control",
    6,
  ],
  "the updater Ctrl+C harness must review all six console API calls",
);

assert.throws(
  () => parseManifestText('{"schema_version":'),
  /malformed manifest JSON/,
  "malformed manifests must fail with a stable diagnostic",
);

{
  const candidate = structuredClone(baseline);
  candidate.deferred_boundaries.push(candidate.deferred_boundaries[0]);
  assert.throws(
    () => validateManifest(candidate),
    /duplicate boundary id/,
    "duplicate reviewed boundary ids must fail",
  );
}

{
  const candidate = structuredClone(baseline);
  candidate.operation_patterns = candidate.operation_patterns.filter(
    ([id]) => id !== "non_unix_lock_stub",
  );
  assert.throws(
    () => validateManifest(candidate),
    /reviewed operation pattern set drift/,
    "the manifest cannot weaken scanning by deleting an operation class",
  );
}

{
  const candidate = structuredClone(baseline);
  candidate.operation_patterns[0][1] = "never-match-this-pattern";
  assert.throws(
    () => validateManifest(candidate),
    /reviewed regex drift/,
    "the manifest cannot weaken scanning by changing a reviewed regex",
  );
}

{
  const candidate = structuredClone(baseline);
  candidate.platform_owner_operations = [];
  assert.throws(
    () => validateManifest(candidate),
    /reviewed operation pattern set drift|platform_owner_operations must be arrays/,
    "native rename primitives in the platform owner must remain inventoried",
  );
}

{
  const candidate = structuredClone(baseline);
  candidate.deferred_boundaries[0][4] = "unowned-future-plan";
  assert.throws(
    () => validateManifest(candidate),
    /unknown deferred owner/,
    "every deferral must point at a closed implementation phase",
  );
}

{
  const candidate = structuredClone(baseline);
  candidate.deferred_boundaries[0][1] = "crates/missing.rs";
  assert.throws(
    () => validateCurrentInventory(candidate, { repoRoot }),
    /inventory path does not exist/,
    "missing reviewed paths must fail",
  );
}

{
  const candidate = structuredClone(baseline);
  candidate.deferred_boundaries[0][3] += 1;
  assert.throws(
    () => validateCurrentInventory(candidate, { repoRoot }),
    /reviewed platform operation count drift/,
    "stale reviewed counts must fail",
  );
}

{
  const relativePath = "crates/deepanvil-runtime/src/goal_actor.rs";
  const original = readFileSync(path.join(repoRoot, relativePath), "utf8");
  const sourceOverrides = new Map([
    [
      relativePath,
      `${original}\nfn regression() { let _ = std::process::Command::new("sh"); }\n`,
    ],
  ]);
  assert.throws(
    () => validateCurrentInventory(baseline, { repoRoot, sourceOverrides }),
    /unreviewed direct platform operation/,
    "source overrides must pass through the same inventory scanner",
  );
}

validateManifest(baseline);
validateCurrentInventory(baseline, { repoRoot });

{
  const relativePath = "crates/deepanvil-runtime/src/visible_fixture_module.rs";
  const sourceOverrides = new Map([
    [
      relativePath,
      String.raw`
#[cfg(test)]
pub(crate) mod tests {
    fn non_portable_fixture() {
        let _ = PathBuf::from("/tmp/visible");
    }
}
`,
    ],
  ]);
  assert.throws(
    () => validatePortableTestFixtures({ repoRoot, sourceOverrides }),
    /host-canonical-path/,
    "portable fixture validation must scan visible cfg(test) modules",
  );
}

{
  const relativePath = "crates/deepanvil-runtime/src/combined_cfg_fixture.rs";
  const sourceOverrides = new Map([
    [
      relativePath,
      String.raw`
#[cfg(all(test, unix))]
mod unix_tests {
    fn non_portable_fixture() {
        let _ = ["sh", "-lc"];
    }
}
`,
    ],
  ]);
  assert.throws(
    () => validatePortableTestFixtures({ repoRoot, sourceOverrides }),
    /direct-unix-command-argv/,
    "portable fixture validation must scan cfg expressions that include test",
  );
}

{
  const relativePath = "crates/deepanvil-runtime/src/raw_protocol_fixture.rs";
  const sourceOverrides = new Map([
    [
      relativePath,
      String.raw`
#[cfg(test)]
mod tests {
    fn non_portable_raw_protocol_fixture() {
        let _ = r#"{"command":["sh","-lc","true"]}"#;
    }
}
`,
    ],
  ]);
  assert.throws(
    () => validatePortableTestFixtures({ repoRoot, sourceOverrides }),
    /direct-unix-command-argv/,
    "portable fixture validation must reject Unix argv embedded in raw protocol requests",
  );
}

{
  const relativePath = "crates/deepanvil-runtime/src/multiple_fixture_modules.rs";
  const sourceOverrides = new Map([
    [
      relativePath,
      String.raw`
#[cfg(test)]
mod first_tests {
    fn non_portable_fixture() {
        let _ = CanonicalPath::try_new(PathBuf::from("/tmp/first")).unwrap();
        // windows-platform-boundary: protocol-shape-only
        let _ = r#"wire shape with braces { "command": ["sh", "-lc"] }"#;
        /* nested comment { /* inner } */ still ignored } */
    }
}

#[cfg(test)]
mod tests {
    fn portable_fixture() {
        let _ = test_canonical_path("second");
    }
}
`,
    ],
  ]);
  assert.throws(
    () => validatePortableTestFixtures({ repoRoot, sourceOverrides }),
    /host-canonical-path/,
    "portable fixture validation must scan every cfg(test) module regardless of its name",
  );
}

{
  const relativePath = "crates/deepanvil-runtime/src/portable_fixture_tests.rs";
  const sourceOverrides = new Map([
    [
      relativePath,
      String.raw`
#[cfg(test)]
mod tests {
    fn non_portable_fixtures() {
        let _ = PathBuf::from("/tmp/deepanvil-test");
        let _ = ["sh", "-lc"];
        let _ = std::path::PathBuf::from( "/tmp/second" );
        let _ = PathBuf::from("/tmp-deepanvil-prefix");
        let _ = vec![String::from("sh"), String::from("-lc")];
        let _ = ["sh".into(), "-lc".to_owned()];
        let _ = ["bash", "-lc"];
    }
}
`,
    ],
  ]);
  assert.throws(
    () => validatePortableTestFixtures({ repoRoot, sourceOverrides }),
    (error) => {
      const fixtureDiagnostics = error.message
        .split("\n")
        .filter((line) => line.includes(relativePath));
      return (
        fixtureDiagnostics.filter((line) => line.includes("host-canonical-path"))
          .length === 3 &&
        fixtureDiagnostics.filter((line) =>
          line.includes("direct-unix-command-argv"),
        ).length === 4
      );
    },
    "portable fixture validation must reject every reviewed host-specific test pattern",
  );
}

{
  const relativePath = "crates/deepanvil-runtime/src/portable_fixture_tests.rs";
  const sourceOverrides = new Map([
    [
      relativePath,
      String.raw`
#[cfg(test)]
mod tests {
    fn portable_fixtures() {
        let _ = test_canonical_path("deepanvil-test");
        let _ = std::env::temp_dir().join("granted");
        let _ = platform_command_argv();
        // Documentation example only: ["sh", "-lc"]
        /* Another documentation example: vec!["bash", "-lc"] */
        // windows-platform-boundary: protocol-shape-only
        let _ = vec!["sh".to_string(), "-lc".to_string()];
    }
}
`,
    ],
  ]);
  assert.doesNotThrow(
    () => validatePortableTestFixtures({ repoRoot, sourceOverrides }),
    "portable fixture validation must accept centralized host-platform helpers",
  );
}

const migratedLockBoundaries = [
  ["crates/deepanvil-runtime/src/goal_actor.rs", "goal runtime"],
  ["crates/deepanvil-runtime/src/runtime_surface/store.rs", "runtime surface owner"],
  ["crates/deepanvil-runtime/src/thread_store/writer.rs", "thread store writer"],
];
for (const [relativePath, label] of migratedLockBoundaries) {
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  assert.ok(
    source.includes("use deepanvil_platform::fs") &&
      source.includes("ExclusiveFileLock::"),
    `${label} must use the cross-platform exclusive file lock`,
  );
}
const closedLockBoundaryIds = new Set([
  "goal-actor-unix-lock",
  "goal-actor-non-unix-lock-stub",
  "runtime-surface-owner-flock-ffi",
  "runtime-surface-non-unix-lock-stub",
  "thread-writer-flock-ffi",
  "thread-writer-non-unix-lock-stub",
]);
for (const [boundaryId] of baseline.deferred_boundaries) {
  assert.ok(
    !closedLockBoundaryIds.has(boundaryId),
    `${boundaryId} must be removed after migrating to the cross-platform lock`,
  );
}
const runtimeSurfaceSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-runtime/src/runtime_surface/store.rs"),
  "utf8",
);
assert.ok(
  /atomic_write\(\s*path,/.test(runtimeSurfaceSource),
  "runtime surface owner epochs must use the cross-platform atomic replacement primitive",
);
assert.ok(
  !baseline.foundation_exceptions.some(
    ([boundaryId]) => boundaryId === "runtime-surface-temp-rename",
  ),
  "runtime surface temp rename must leave the foundation exception list",
);

const atomicPersistenceBoundaries = [
  [
    "crates/deepanvil-core/src/config/folder_trust.rs",
    "atomic_write",
    "folder trust",
  ],
  [
    "crates/deepanvil-runtime/src/workflow/state.rs",
    "atomic_write",
    "workflow state",
  ],
  ["crates/deepanvil-runtime/src/tasks.rs", "atomic_write", "task state"],
  [
    "crates/deepanvil-runtime/src/workflow/command.rs",
    "atomic_write",
    "workflow launch record",
  ],
  [
    "crates/deepanvil-runtime/src/thread_store/writer.rs",
    "atomic_write_with",
    "thread transcript rewrite",
  ],
  [
    "crates/deepanvil-runtime/src/workflow/ipc.rs",
    "atomic_write",
    "workflow IPC state",
  ],
];
for (const [relativePath, primitive, label] of atomicPersistenceBoundaries) {
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  assert.ok(
    source.includes(primitive),
    `${label} must use the cross-platform atomic replacement primitive`,
  );
}
const closedTempRenameBoundaryIds = new Set([
  "folder-trust-temp-rename",
  "workflow-state-temp-rename",
  "tasks-temp-rename",
  "workflow-command-temp-rename",
  "thread-writer-temp-rename",
  "workflow-ipc-temp-rename",
]);
for (const [boundaryId] of baseline.foundation_exceptions) {
  assert.ok(
    !closedTempRenameBoundaryIds.has(boundaryId),
    `${boundaryId} must leave the foundation exception list`,
  );
}

const atomicJobSpawnContracts = [
  ["crates/deepanvil-core/src/verification.rs", "launch_user_trusted("],
  ["crates/deepanvil-mcp/src/transport/stdio.rs", "launch_user_trusted("],
  ["crates/deepanvil-runtime/src/hooks.rs", "launch_user_trusted("],
  ["crates/deepanvil-runtime/src/subagent_async_worker.rs", "launch_user_trusted("],
  ["crates/deepanvil-runtime/src/subagent_async_worker.rs", "launch_user_trusted_worker("],
  ["crates/deepanvil-runtime/src/update_check.rs", "launch_user_trusted_detached("],
  ["crates/deepanvil-runtime/src/workflow/command.rs", "launch_user_trusted_detached("],
  ["crates/deepanvil-runtime/src/workflow/host.rs", "launch_user_trusted("],
  ["crates/deepanvil-runtime/src/shell_session.rs", "broker.launch(process, capability)"],
  [
    "crates/deepanvil-tools/src/bash.rs",
    "spawn_with_enforcement_decision_profile(",
  ],
  ["crates/deepanvil-tools/src/external.rs", "spawn_with_capability_profile("],
  ["crates/deepanvil-tools/src/git.rs", "spawn_user_trusted("],
];
for (const [relativePath, marker] of atomicJobSpawnContracts) {
  const source = readFileSync(path.join(repoRoot, relativePath), "utf8");
  assert.ok(
    source.includes(marker),
    `${relativePath} must enter the execution broker before creating its Windows child`,
  );
}
const grepSource = readNormalizedSource("crates/deepanvil-tools/src/grep.rs").split("\n#[cfg(test)]\nmod tests")[0];
assert.match(grepSource, /open_file_in\(/, "grep must use verified file handles");
assert.doesNotMatch(
  grepSource,
  /(?:Command::new|crate::process::spawn_)/,
  "grep must search in process",
);
const verificationSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-core/src/verification.rs"),
  "utf8",
);
assert.match(
  verificationSource,
  /fn kill_child_tree_without_job\(child: &mut Child\) \{[\s\S]*?#\[cfg\(not\(windows\)\)\][\s\S]*?child\.kill\(\)/,
  "verifier cleanup must not bypass Windows Job Object ownership",
);

const processSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-platform/src/process.rs"),
  "utf8",
);
const shellResolverSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-platform/src/shell/resolve.rs"),
  "utf8",
);
assert.ok(
  shellResolverSource.includes("is_current_directory_executable"),
  "Windows shell lookup must reject executables from the current directory",
);
assert.ok(
  shellResolverSource.includes("resolve_program"),
  "Windows process lookup must resolve PATHEXT launcher shims",
);
assert.ok(
  readFileSync(path.join(repoRoot, "crates/deepanvil-mcp/src/transport/stdio.rs"), "utf8").includes("resolve_program(command)"),
  "MCP stdio launches must use the Windows PATHEXT-aware program resolver",
);
const toolProcessSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-tools/src/process.rs"),
  "utf8",
);
for (const marker of [
  "command.creation_flags(CREATE_SUSPENDED | flags)",
  "Self::spawn_with_lifetime(command, None, true, CREATE_NO_WINDOW)",
  "AssignProcessToJobObject(job.handle, process)",
  "resume_process_threads(child.id())",
  "spawn_named_or_inherited",
]) {
  assert.ok(
    processSource.includes(marker),
    `Windows atomic Job spawn must contain ${marker}`,
  );
}
assert.ok(
  processSource.indexOf("AssignProcessToJobObject(job.handle, process)") <
    processSource.indexOf("resume_process_threads(child.id())"),
  "Windows child must enter its Job Object before any thread resumes",
);
assert.ok(
  !toolProcessSource.includes("let _process_job = ProcessJob::attach(child_pid)"),
  "process waiters must receive the Job lease created at spawn time",
);

const nativeSpawnSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-platform/src/process/windows_spawn.rs"),
  "utf8",
);
for (const marker of ["PROC_THREAD_ATTRIBUTE_HANDLE_LIST", "PROC_THREAD_ATTRIBUTE_JOB_LIST"]) {
  assert.ok(nativeSpawnSource.includes(marker), `shared Windows attributes must contain ${marker}`);
}
assert.ok(
  nativeSpawnSource.indexOf("AssignProcessToJobObject(job, info.hProcess)") <
    nativeSpawnSource.indexOf("ResumeThread(thread.as_raw_handle())"),
  "a restricted Windows child must enter its Job Object before resuming",
);
const terminalSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-platform/src/terminal.rs"),
  "utf8",
);
for (const relativePath of [
  "crates/deepanvil-platform/src/terminal.rs",
  "crates/deepanvil-windows-sandbox/src/spawn.rs",
]) {
  assert.match(
    readNormalizedSource(relativePath),
    /let result = \{\s+let _spawn = lock_windows_spawn\(\);\s+unsafe \{\s*\(api\.create\)\(/,
    `${relativePath} must hold the Windows spawn lock while CreatePseudoConsole starts conhost`,
  );
}
assert.match(
  terminalSource,
  /get_current_dir\(\)\s*\.map\(windows_launch_current_dir\)/,
  "Windows ConPTY must pass its working directory through the shared Win32 normalization",
);
assert.ok(
  !terminalSource.includes("portable_pty"),
  "Windows ConPTY ownership must not use a spawn-before-Job abstraction",
);
for (const marker of [
  "ProcessJob::create_unassigned(job_name)",
  "attributes.set_job(process_job.raw_handle())",
  "STARTF_USESTDHANDLES",
]) {
  assert.ok(
    terminalSource.includes(marker),
    `Windows ConPTY spawn must contain ${marker}`,
  );
}
for (const marker of ["CREATE_SUSPENDED", "ResumeThread(thread.raw())", "ProcessJob::attach(info.dwProcessId)"]) {
  assert.ok(
    !terminalSource.includes(marker),
    `Windows ConPTY spawn must atomically assign its Job Object instead of using ${marker}`,
  );
}

const clipboardSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-tui/src/clipboard.rs"),
  "utf8",
);
for (const marker of ["OpenClipboard", "CF_UNICODETEXT", "SetClipboardData"]) {
  assert.ok(
    clipboardSource.includes(marker),
    `Windows clipboard fallback must use the Unicode clipboard API: ${marker}`,
  );
}
assert.ok(
  !clipboardSource.includes('"powershell.exe"'),
  "Windows clipboard fallback must not spawn PowerShell",
);

const sandboxSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-runtime/src/shell_session.rs"),
  "utf8",
);
for (const marker of ["verify_setup", "SETUP_HELPER_VERSION"]) {
  assert.ok(
    sandboxSource.includes(marker),
    `Windows sandbox runtime must validate setup receipts: ${marker}`,
  );
}
const setupHelperSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-windows-sandbox-setup/src/main.rs"),
  "utf8",
);
assert.ok(
  setupHelperSource.includes("ensure_appcontainer_profile"),
  "Windows setup helper must provision the stable AppContainer profile",
);
const runnerSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-windows-runner/src/main.rs"),
  "utf8",
);
assert.ok(
  runnerSource.includes("native_runner_launches_absolute_windows_program"),
  "Windows runner must include a real native execution contract",
);
for (const marker of ["forward_stdin", "MAX_FORWARDED_STDIN_BYTES", "spawn_scoped_worker"]) {
  assert.ok(
    runnerSource.includes(marker),
    `Windows runner must enforce its bounded stdin/job contract: ${marker}`,
  );
}
const asyncWorkerSource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-runtime/src/subagent_async_worker.rs"),
  "utf8",
);
for (const marker of [
  "spawn_async_subagent_worker_via_runner",
  'windows_helper_path(executable_dir, "windows-runner")',
  "forward_stdin",
  "contains_process(pid)",
]) {
  assert.ok(
    asyncWorkerSource.includes(marker),
    `Windows async workers must use the runtime-owned runner boundary: ${marker}`,
  );
}
assert.doesNotMatch(
  asyncWorkerSource,
  /WindowsRunnerLaunchRequest[\s\S]{0,180}serde\(rename_all = "camelCase"\)/,
  "Windows runner request fields must retain the snake_case protocol names",
);
assert.ok(
  setupHelperSource.includes("native_setup_provisions_and_checks_profile_receipt"),
  "Windows setup helper must include a real native profile contract",
);
for (const marker of ["SetupOperation::Repair", "SetupOperation::Remove", "repair_setup", "remove_setup"]) {
  assert.ok(
    setupHelperSource.includes(marker),
    `Windows setup helper must expose lifecycle operation ${marker}`,
  );
}
const capabilitySource = readFileSync(
  path.join(repoRoot, "crates/deepanvil-windows-sandbox/src/capabilities.rs"),
  "utf8",
);
