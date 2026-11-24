import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { test } from "node:test";
import { sourceHome, sourceApiKey, withoutProviderSettings, withoutDeepAnvilSettings } from "../scripts/release/source-home.mjs";

test("the migration process-table fixture reader stays exclusive to debug builds", () => {
  const repositoryRoot = path.resolve(import.meta.dirname, "..");
  const hook = "TEST_MIGRATION_PROCESS_TABLE";

  function gitFiles() {
    if (!existsSync(path.join(repositoryRoot, ".git"))) return null;
    try {
      return execFileSync("git", ["ls-files", "-z", "--cached", "--others", "--exclude-standard"], {
        cwd: repositoryRoot,
        encoding: "utf8",
        stdio: ["ignore", "pipe", "pipe"],
      }).split("\0").filter((file) =>
        file && lstatSync(path.join(repositoryRoot, file), { throwIfNoEntry: false })?.isFile());
    } catch {
      // Source archives and separately mounted worktrees can lack git metadata.
      return null;
    }
  }

  const repositoryFiles = gitFiles();
  function filesUnder(directory) {
    if (repositoryFiles) {
      return repositoryFiles.filter((file) => file.startsWith(`${directory}/`));
    }
    const absolute = path.join(repositoryRoot, directory);
    if (!existsSync(absolute)) return [];
    return readdirSync(absolute, { withFileTypes: true }).flatMap((entry) => {
      const child = path.posix.join(directory, entry.name);
      if (entry.isDirectory()) return filesUnder(child);
      return entry.isFile() ? [child] : [];
    });
  }

  const sourceFiles = [
    ...filesUnder("src"),
    ...readdirSync(path.join(repositoryRoot, "crates"), { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .flatMap((entry) => filesUnder(path.posix.join("crates", entry.name, "src"))),
  ];
  const readers = sourceFiles.sort().flatMap((file) => {
    const source = readFileSync(path.join(repositoryRoot, file), "utf8");
    return source.includes(hook) ? [{ file, source }] : [];
  });
  assert.deepEqual(readers.map(({ file }) => file), ["crates/deepanvil-tui/src/migration_prompt.rs"],
    "only the guarded migration prompt may read the fixture process table");

  const manifests = repositoryFiles
    ? repositoryFiles.filter((file) => path.posix.basename(file) === "Cargo.toml")
    : ["Cargo.toml", ...filesUnder("crates").filter((file) => path.posix.basename(file) === "Cargo.toml")];
  const configurationFiles = new Set([
    ...manifests,
    ...[".cargo", ".github", "scripts"].flatMap(filesUnder),
  ]);
  const debugAssertionSettings = [
    /\bdebug-assertions["']?\s*=\s*(?:true|1|yes|on)\b/i,
    /\bCARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS\b/,
    /(?:-C|--codegen)(?:[\s='",\x1f]|\\u001f|\\x1f)*debug[-_]assertions\b/i,
  ];
  const enabledSettings = [...configurationFiles].filter((file) => {
    const source = readFileSync(path.join(repositoryRoot, file), "utf8");
    return debugAssertionSettings.some((setting) => setting.test(source));
  });
  assert.deepEqual(enabledSettings, [], "release debug assertions must not be enabled by repository configuration");

  const source = readers[0].source;
  assert.equal(source.split(hook).length - 1, 1, "every fixture reader must be guarded");
  const implementation = source.match(/^fn list_migration_processes\(\)[\s\S]*?^\}/m)?.[0];
  const code = implementation
    ?.replace(/\/\*[\s\S]*?\*\//g, "")
    .replace(/\/\/[^\n]*/g, "")
    .replace(/\s+/g, "");
  assert.equal(code,
    'fnlist_migration_processes()->io::Result<Vec<(u32,String)>>{'
      + '#[cfg(all(debug_assertions,unix))]ifletSome(table)=std::env::var_os("DEEPANVIL_' + hook + '"){'
      + 'returnserde_json::from_slice(&std::fs::read(table)?).map_err(io::Error::other);}'
      + 'home_migration::list_system_processes()}',
    "the process-table fixture reader must stay directly gated by cfg(all(debug_assertions, unix))");
});

function exercise(t, resolve) {
  const account = mkdtempSync(path.join(tmpdir(), "deepanvil-home-port-"));
  t.after(() => rmSync(account, { recursive: true, force: true }));
  const legacy = path.join(account, ".deepanvil");
  const current = path.join(account, ".deepanvil");
  assert.equal(resolve(account, {}), current);
  mkdirSync(legacy);
  mkdirSync(current);
  writeFileSync(path.join(current, "config.toml"), "# stray");
  assert.equal(resolve(account, {}), legacy);
  assert.equal(resolve(account, { DEEPANVIL_HOME: "  ", DEEPANVIL_HOME: "/unused" }), legacy);
  assert.equal(resolve(account, { DEEPANVIL_HOME: "/explicit" }), "/explicit");
  for (const name of [".deepanvil-home", "migrated-from-deepanvil.json"]) {
    const marker = path.join(current, name);
    writeFileSync(marker, "");
    assert.equal(resolve(account, {}), current);
    rmSync(marker);
  }
  rmSync(current, { recursive: true, force: true });
  const external = path.join(account, "external");
  mkdirSync(external);
  mkdirSync(current);
  rmSync(legacy, { recursive: true, force: true });
  symlinkSync(external, legacy);
  assert.equal(resolve(account, {}), legacy);
  rmSync(legacy);
  symlinkSync(".deepanvil", legacy);
  assert.equal(resolve(account, {}), current);
}

test("release credential lookup respects the home markers", (t) => exercise(t, sourceHome));

test("LIVE TUI home pin respects the home markers", { skip: process.platform === "win32" }, (t) => {
  const script = readFileSync(new URL("./tui-e2e/deepanvil-extended.sh", import.meta.url), "utf8");
  const implementation = script.match(/^resolve_live_home\(\) \{[\s\S]*?^\}/m)?.[0];
  assert.ok(implementation);
  exercise(t, (account, env) => execFileSync("/bin/bash", ["--norc", "-c", `${implementation}\nresolve_live_home "$1"`, "bash", account], { env: { HOME: account, ...env }, encoding: "utf8" }).trimEnd());
});


test("release API keys prefer DeepAnvil, then DeepAnvil, then the marked home", (t) => {
  const account = mkdtempSync(path.join(tmpdir(), "deepanvil-key-port-"));
  t.after(() => rmSync(account, { recursive: true, force: true }));
  for (const name of [".deepanvil", ".deepanvil"]) {
    const home = path.join(account, name);
    mkdirSync(home);
    writeFileSync(path.join(home, "auth.json"), JSON.stringify({ DEEPSEEK_API_KEY: `file:${name}` }));
  }
  assert.equal(sourceApiKey({ DEEPANVIL_API_KEY: "fixture-deepanvil", DEEPANVIL_API_KEY: "fixture-deepanvil" }, account), "fixture-deepanvil");
  assert.equal(sourceApiKey({ DEEPANVIL_API_KEY: " ", DEEPANVIL_API_KEY: "fixture-deepanvil" }, account), "fixture-deepanvil");
  assert.equal(sourceApiKey({ DEEPSEEK_API_KEY: "fixture-provider" }, account), "fixture-provider");
  assert.equal(sourceApiKey({}, account), "file:.deepanvil");
  writeFileSync(path.join(account, ".deepanvil", ".deepanvil-home"), "");
  assert.equal(sourceApiKey({}, account), "file:.deepanvil");
});

test("child environments exclude host DeepAnvil overrides and keep explicit harness controls", () => {
  const env = { DEEPANVIL_API_KEY: "host-key", DEEPANVIL_BASE_URL: "http://host.invalid", DEEPANVIL_MODEL: "host-model",
    DEEPANVIL_HOME: "/host/home", DEEPANVIL_FUTURE_SETTING: "host", NODE_OPTIONS: "--inspect",
    DEEPANVIL_RELEASE_FAKE_SCENARIO: "fixture", PATH: "/fixture/bin" };
  assert.deepEqual(withoutDeepAnvilSettings(env), { DEEPANVIL_RELEASE_FAKE_SCENARIO: "fixture", PATH: "/fixture/bin" });
  assert.equal(env.DEEPANVIL_API_KEY, "host-key");
});

test("release children retain only named fixture switches under product prefixes", () => {
  const settings = Object.fromEntries(["DEEPANVIL", "DEEPANVIL", "DEEPSEEK"].flatMap((prefix) =>
    ["API_KEY", "BASE_URL", "MODEL", "REASONING_EFFORT", "MODE", "STRICT_TOOLS", "SHELL", "PRICING_URL", "SUMMARY_DEBUG"].map((suffix) => [`${prefix}_${suffix}`, "host-fixture"]),
  ));
  const controls = {
    PATH: "/fixture/bin",
    DEEPANVIL_FAKE_BAD_CLI: "1",
    DEEPANVIL_FAKE_GOAL_PAUSE_REASON: "fixture",
    DEEPANVIL_FAKE_GOAL_PLAN_PERSISTED_INTENTS: "1",
    DEEPANVIL_FAKE_GOAL_BLOCKED_OUTER_TURNS: "2",
    DEEPANVIL_FAKE_GOAL_BLOCKED_CONTINUATIONS: "1",
    DEEPANVIL_FAKE_GOAL_RETRY_COUNT: "2",
    DEEPANVIL_RELEASE_FAKE_SCENARIO: "fixture",
    DEEPANVIL_RELEASE_FAKE_LOG: "/fixture/log",
    DEEPANVIL_FIXTURE_VERSION_BRAND: "deepanvil",
  };
  const env = { ...settings, ...controls, DEEPANVIL_HOME: "/fixture/source", DEEPANVIL_HOME: "/fixture/legacy",
    DEEPANVIL_FAKE_UNRECOGNIZED: "host-fixture", DEEPANVIL_ACCEPTANCE_KEEP: "1", DeepAnvil_Mode: "host-fixture" };
  assert.deepEqual(withoutProviderSettings(env), controls);
  assert.equal(sourceApiKey(env, "/unused"), "host-fixture");
});
