import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { test } from "node:test";
import { sourceHome, sourceApiKey, withoutProviderSettings, withoutDeepAnvilSettings } from "../scripts/release/source-home.mjs";

test("source home is the account deepanvil directory or a non-blank DEEPANVIL_HOME override", () => {
  const account = "/tmp/account";
  assert.equal(sourceHome(account, {}), path.join(account, ".deepanvil"));
  assert.equal(sourceHome(account, { DEEPANVIL_HOME: "  " }), path.join(account, ".deepanvil"));
  assert.equal(sourceHome(account, { DEEPANVIL_HOME: "/explicit" }), "/explicit");
});

test("release API keys prefer DEEPANVIL_API_KEY, then DEEPSEEK_API_KEY, then auth.json", (t) => {
  const account = mkdtempSync(path.join(tmpdir(), "deepanvil-key-"));
  t.after(() => rmSync(account, { recursive: true, force: true }));
  const home = path.join(account, ".deepanvil");
  mkdirSync(home);
  writeFileSync(path.join(home, "auth.json"), JSON.stringify({ DEEPSEEK_API_KEY: "file-key" }));
  assert.equal(sourceApiKey({ DEEPANVIL_API_KEY: "deepanvil-key", DEEPSEEK_API_KEY: "provider-key" }, account), "deepanvil-key");
  assert.equal(sourceApiKey({ DEEPANVIL_API_KEY: " ", DEEPSEEK_API_KEY: "provider-key" }, account), "provider-key");
  assert.equal(sourceApiKey({}, account), "file-key");
});

test("child environments exclude host DeepAnvil overrides and keep explicit harness controls", () => {
  const env = { DEEPANVIL_API_KEY: "host-key", DEEPANVIL_BASE_URL: "http://host.invalid", DEEPANVIL_MODEL: "host-model",
    DEEPANVIL_HOME: "/host/home", DEEPANVIL_FUTURE_SETTING: "host", NODE_OPTIONS: "--inspect",
    DEEPANVIL_RELEASE_FAKE_SCENARIO: "fixture", PATH: "/fixture/bin" };
  assert.deepEqual(withoutDeepAnvilSettings(env), { DEEPANVIL_RELEASE_FAKE_SCENARIO: "fixture", PATH: "/fixture/bin" });
  assert.equal(env.DEEPANVIL_API_KEY, "host-key");
});

test("release children retain only named fixture switches under product prefixes", () => {
  const settings = Object.fromEntries(["DEEPANVIL", "DEEPSEEK"].flatMap((prefix) =>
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
  const env = { ...settings, ...controls, DEEPANVIL_HOME: "/fixture/source",
    DEEPANVIL_FAKE_UNRECOGNIZED: "host-fixture", DEEPANVIL_ACCEPTANCE_KEEP: "1", DeepAnvil_Mode: "host-fixture" };
  assert.deepEqual(withoutProviderSettings(env), controls);
  assert.equal(sourceApiKey(env, "/unused"), "host-fixture");
});
