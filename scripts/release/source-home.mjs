import { lstatSync, readFileSync, realpathSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";

export function sourceHome(account = os.homedir(), env = process.env) {
  const override = env.DEEPANVIL_HOME ?? env.DEEPANVIL_HOME;
  if (override?.trim()) return override;
  const current = path.join(account, ".deepanvil");
  const legacy = path.join(account, ".deepanvil");
  const isFile = (name) => statSync(path.join(current, name), { throwIfNoEntry: false })?.isFile();
  if (statSync(current, { throwIfNoEntry: false })?.isDirectory()
      && (isFile(".deepanvil-home") || isFile("migrated-from-deepanvil.json"))) return current;
  const legacyMeta = lstatSync(legacy, { throwIfNoEntry: false });
  if (statSync(legacy, { throwIfNoEntry: false })?.isDirectory()) {
    if (!legacyMeta.isSymbolicLink()) return legacy;
    try {
      if (!statSync(current, { throwIfNoEntry: false })?.isDirectory()
          || realpathSync(legacy) !== realpathSync(current)) return legacy;
    } catch {}
  }
  return current;
}

export function sourceApiKey(env = process.env, account = os.homedir()) {
  for (const name of ["DEEPANVIL_API_KEY", "DEEPANVIL_API_KEY", "DEEPSEEK_API_KEY"]) {
    if (env[name]?.trim()) return env[name];
  }
  try {
    const key = JSON.parse(readFileSync(path.join(sourceHome(account, env), "auth.json"), "utf8"))?.DEEPSEEK_API_KEY;
    if (typeof key === "string" && key.trim()) return key;
  } catch (error) {
    if (error.code !== "ENOENT" && error.code !== "ENOTDIR") throw error;
  }
}

// Fixture children receive their product settings explicitly. Keep harness controls
// such as DEEPANVIL_RELEASE_FAKE_SCENARIO while removing inherited DeepAnvil overrides.
export function withoutDeepAnvilSettings(env = process.env) {
  return Object.fromEntries(Object.entries(env).filter(([name]) => !name.startsWith("DEEPANVIL_") && name !== "NODE_OPTIONS"));
}

const fixtureSwitches = new Set([
  "DEEPANVIL_FAKE_BAD_CLI", // Makes the e2e CLI stub return the wrong sentinel.
  "DEEPANVIL_FAKE_GOAL_PAUSE_REASON", // Overrides the Cargo stub's cancellation reason.
  "DEEPANVIL_FAKE_GOAL_PLAN_PERSISTED_INTENTS", // Overrides its read-only Plan-mode intent count.
  "DEEPANVIL_FAKE_GOAL_BLOCKED_OUTER_TURNS", // Overrides the blocked audit fixture.
  "DEEPANVIL_FAKE_GOAL_BLOCKED_CONTINUATIONS", // Overrides the blocked audit continuation count.
  "DEEPANVIL_FAKE_GOAL_RETRY_COUNT", // Overrides the Cargo stub's run-wide verifier retry count.
  "DEEPANVIL_RELEASE_FAKE_SCENARIO", // Selects a fake ACP, server, or TUI trace.
  "DEEPANVIL_RELEASE_FAKE_LOG", // Sets the fake TUI child's invocation log.
  "DEEPANVIL_FIXTURE_VERSION_BRAND", // Selects the name the fake binary's --version line prints.
]);

export function withoutProviderSettings(env = process.env) {
  return Object.fromEntries(Object.entries(env).filter(([name]) => {
    const upper = name.toUpperCase();
    return fixtureSwitches.has(name) || (!/^(DEEPANVIL_|DEEPANVIL_|DEEPSEEK_)/.test(upper) && upper !== "NODE_OPTIONS");
  }));
}

export function writeRealApiConfig(home, settings = "") {
  writeFileSync(path.join(home, "config.toml"), `update_check = false\nauto_memory = false\n${settings}`, { mode: 0o600 });
}

export function realApiEnv(home, key) {
  return {
    ...withoutProviderSettings(),
    DEEPANVIL_HOME: home,
    DEEPANVIL_HOME: home,
    ...(key ? { DEEPANVIL_API_KEY: key, DEEPANVIL_API_KEY: key } : {}),
  };
}
