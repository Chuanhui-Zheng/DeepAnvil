#!/usr/bin/env node

import { realApiEnv, sourceApiKey, withoutProviderSettings, writeRealApiConfig } from "./source-home.mjs";
import { execFileSync, spawn } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import os from "node:os";
import readline from "node:readline";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";

const repoRoot = path.resolve(import.meta.dirname, "..", "..");
const cliSentinel = "DEEPANVIL_REAL_E2E_OK";
const historyReplaySentinel = "DEEPANVIL_HISTORY_REPLAY_OK";
const historyReplayCallId = "legacy-missing-tool-call";
const stableThreadIdentitySentinel = `DEEPANVIL_STABLE_THREAD_IDENTITY_OK_${Date.now()}_${process.pid}`;
const stableThreadIdentityReadySentinel = "DEEPANVIL_STABLE_THREAD_IDENTITY_READY";
const serverSentinel = "DEEPANVIL_SERVER_REAL_OK";
const serverThreadSentinel = `DEEPANVIL_SERVER_THREAD_MEMORY_OK_${Date.now()}_${process.pid}`;
const serverThreadReadySentinel = "READY";
const serverThreadTitle = `DEEPANVIL server thread metadata e2e ${serverThreadSentinel}`;
const serverResumeSentinel = `DEEPANVIL_SERVER_RESUME_OK_${Date.now()}_${process.pid}`;
// The Goal Mode matrix includes three blocked turns, two cancellable setups,
// one possible full-scenario retry, and time for build and shutdown.
const defaultGoalModeTimeoutMs = 960_000;

function parseArgs(argv) {
  const args = {
    deepanvilBin: path.join(repoRoot, "target", "debug", "deepanvil"),
    maxBudget: "0.02",
    timeoutMs: 180000,
    goalModeTimeoutMs: defaultGoalModeTimeoutMs,
    skipBuild: false,
    skipProviderSummary: false,
    skipProviderVision: false,
    skipGoalMode: false,
    skipCli: false,
    skipServer: false,
  };

  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === "--deepanvil-bin") {
      args.deepanvilBin = argv[++index];
    } else if (arg === "--max-budget") {
      args.maxBudget = argv[++index];
    } else if (arg === "--timeout-ms") {
      args.timeoutMs = Number.parseInt(argv[++index], 10);
    } else if (arg === "--goal-mode-timeout-ms") {
      args.goalModeTimeoutMs = Number.parseInt(argv[++index], 10);
    } else if (arg === "--skip-build") {
      args.skipBuild = true;
    } else if (arg === "--skip-provider-summary") {
      args.skipProviderSummary = true;
    } else if (arg === "--skip-provider-vision") {
      args.skipProviderVision = true;
    } else if (arg === "--skip-goal-mode") {
      args.skipGoalMode = true;
    } else if (arg === "--skip-cli") {
      args.skipCli = true;
    } else if (arg === "--skip-server") {
      args.skipServer = true;
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }

  if (!args.deepanvilBin) {
    throw new Error("--deepanvil-bin must not be empty");
  }
  if (!args.maxBudget || Number.isNaN(Number(args.maxBudget)) || Number(args.maxBudget) <= 0) {
    throw new Error("--max-budget must be a positive number");
  }
  if (!Number.isInteger(args.timeoutMs) || args.timeoutMs <= 0) {
    throw new Error("--timeout-ms must be a positive integer");
  }
  if (!Number.isInteger(args.goalModeTimeoutMs) || args.goalModeTimeoutMs <= 0) {
    throw new Error("--goal-mode-timeout-ms must be a positive integer");
  }

  return args;
}

function commandLabel(command, args) {
  return [command, ...args].join(" ");
}

function run(command, args, options = {}) {
  try {
    return execFileSync(command, args, {
      cwd: repoRoot,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
      timeout: options.timeoutMs,
      ...options,
    });
  } catch (error) {
    const stdout = error.stdout ? `\nstdout:\n${error.stdout}` : "";
    const stderr = error.stderr ? `\nstderr:\n${error.stderr}` : "";
    throw new Error(`Command failed: ${commandLabel(command, args)}${stdout}${stderr}`);
  }
}

function killProcessGroup(child) {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  try {
    process.kill(-child.pid, "SIGKILL");
  } catch {
    try {
      child.kill("SIGKILL");
    } catch {
      // The child may exit between the status check and signal.
    }
  }
}

function runBuild(args) {
  if (args.skipBuild) {
    console.log("Build skipped");
    return;
  }

  run("cargo", ["build", "--bin", "deepanvil"], { env: withoutProviderSettings(), timeoutMs: args.timeoutMs });
  console.log("Build verified");
}

function runProviderSummary(args) {
  if (args.skipProviderSummary) {
    console.log("Provider summary real API e2e skipped");
    return;
  }

  const output = run("cargo", ["run", "-p", "deepanvil-provider", "--example", "summary_render_realapi"], {
    env: realApiEnv(args.home, args.key),
    timeoutMs: args.timeoutMs,
  });
  if (!output.includes("ALL TARGETS MET")) {
    throw new Error(`Provider summary real API e2e did not report ALL TARGETS MET:\n${output}`);
  }
  console.log("Provider summary real API e2e verified");
}

function runProviderVision(args) {
  if (args.skipProviderVision) {
    console.log("Provider vision real API e2e skipped");
    return;
  }

  const output = run("cargo", ["run", "-p", "deepanvil-provider", "--example", "vision_realapi"], {
    env: realApiEnv(args.home, args.key),
    timeoutMs: args.timeoutMs,
  });
  if (!output.includes("vision smoke ok:")) {
    throw new Error(`Provider vision real API e2e did not report success:\n${output}`);
  }
  console.log("Provider vision real API e2e verified");
}

function parseGoalMetrics(line, label) {
  const separator = line.indexOf(":");
  if (separator < 0) {
    throw new Error(`${label} is missing a metric separator: ${line}`);
  }
  const entries = line
    .slice(separator + 1)
    .trim()
    .split(/\s+/)
    .map((entry) => entry.split("="));
  if (entries.some(([key, value, extra]) => !key || value === undefined || extra !== undefined)) {
    throw new Error(`${label} contains a malformed metric: ${line}`);
  }
  return Object.fromEntries(entries);
}

function requireGoalInteger(metrics, key, { positive = false } = {}) {
  const value = Number(metrics[key]);
  if (!Number.isInteger(value) || (positive ? value <= 0 : value < 0)) {
    const qualifier = positive ? "positive " : "non-negative ";
    throw new Error(`Goal Mode real API missing ${qualifier}${key}: ${JSON.stringify(metrics)}`);
  }
  return value;
}

function runGoalMode(args) {
  if (args.skipGoalMode) {
    console.log("Goal Mode real API e2e skipped");
    return;
  }

  const home = mkdtempSync(path.join(os.tmpdir(), "deepanvil-goal-mode-e2e-"));
  let verified = false;
  try {
    writeRealApiConfig(home);
    const output = run(
      "cargo",
      [
        "run",
        "-p",
        "deepanvil-runtime",
        "--example",
        "goal_mode_realapi",
        "--",
        "--max-budget",
        args.maxBudget,
      ],
      { env: realApiEnv(home, args.key), timeoutMs: args.goalModeTimeoutMs },
    );
    const lines = output.split(/\r?\n/);
    const scenarioLines = lines.filter((line) =>
      line.startsWith("Goal Mode real API scenario verified:"),
    );
    const scenarios = new Map();
    for (const line of scenarioLines) {
      const metrics = parseGoalMetrics(line, "Goal Mode real API scenario");
      if (!metrics.scenario || scenarios.has(metrics.scenario)) {
        throw new Error(`Goal Mode real API duplicate or unnamed scenario: ${line}`);
      }
      scenarios.set(metrics.scenario, metrics);
    }

    const expected = {
      completion: { state: "complete", reason: "verified_complete", verifier: true, outerTurns: 1 },
      plan_mode_read_only: {
        state: "paused",
        reason: "paused",
        rejectionCode: "plan_mode",
        pauseReason: "user",
        readOnly: true,
        outerTurns: 1,
      },
      blocked: { state: "blocked", reason: "verified_blocked", verifier: true, outerTurns: 3, continuations: 2 },
      cancellation: {
        state: "paused",
        reason: "paused",
        pauseReason: "user",
        cancelled: true,
        outerTurns: 1,
      },
      resume: {
        state: "complete",
        reason: "verified_complete",
        verifier: true,
        resumed: true,
        outerTurns: 2,
      },
    };
    if (
      scenarios.size !== Object.keys(expected).length ||
      Object.keys(expected).some((scenario) => !scenarios.has(scenario))
    ) {
      throw new Error(
        `Goal Mode real API scenario matrix mismatch: expected=${Object.keys(expected).join(",")} actual=${[
          ...scenarios.keys(),
        ].join(",")}`,
      );
    }

    for (const [scenario, contract] of Object.entries(expected)) {
      const metrics = scenarios.get(scenario);
      for (const key of ["outer_turns", "usage_events", "charged_tokens", "journal_goal_events"]) {
        requireGoalInteger(metrics, key, { positive: true });
      }
      for (const key of [
        "update_goal_requests",
        "update_goal_acks",
        "accepted_acks",
        "rejected_acks",
        "persisted_intents",
        "verifier_outcomes",
        "verifier_tokens",
        "cost_micros",
        "continuations",
        "stale_continuations",
        "in_flight_runs",
      ]) {
        requireGoalInteger(metrics, key);
      }
      if (
        metrics.state !== contract.state ||
        metrics.reason !== contract.reason ||
        (contract.rejectionCode && metrics.rejection_code !== contract.rejectionCode) ||
        (contract.pauseReason && metrics.pause_reason !== contract.pauseReason) ||
        metrics.update_goal_requests !== metrics.update_goal_acks ||
        Number(metrics.accepted_acks) + Number(metrics.rejected_acks) !==
          Number(metrics.update_goal_acks) ||
        Number(metrics.outer_turns) !== contract.outerTurns ||
        Number(metrics.continuations) !== (contract.continuations ?? 0) ||
        metrics.stale_continuations !== "0" ||
        metrics.in_flight_runs !== "0"
      ) {
        throw new Error(`Goal Mode real API ${scenario} audit mismatch: ${JSON.stringify(metrics)}`);
      }
      if (metrics.persisted_intents !== metrics.accepted_acks) {
        throw new Error(
          `Goal Mode real API ${scenario} persistence mismatch: ${JSON.stringify(metrics)}`,
        );
      }
      if (
        contract.verifier &&
        (requireGoalInteger(metrics, "verifier_outcomes", { positive: true }) < 1 ||
          requireGoalInteger(metrics, "verifier_tokens", { positive: true }) < 1)
      ) {
        throw new Error(`Goal Mode real API ${scenario} missed verifier audit`);
      }
      if (
        contract.readOnly &&
        (metrics.update_goal_requests !== "0" ||
          metrics.update_goal_acks !== "0" ||
          metrics.persisted_intents !== "0" ||
          metrics.verifier_outcomes !== "0" ||
          metrics.verifier_tokens !== "0")
      ) {
        throw new Error(`Goal Mode real API ${scenario} invoked a mutation in Plan Mode`);
      }
      if (
        contract.cancelled &&
        (metrics.update_goal_requests !== "0" ||
          metrics.update_goal_acks !== "0" ||
          metrics.verifier_outcomes !== "0")
      ) {
        throw new Error(`Goal Mode real API ${scenario} crossed a terminal-intent boundary`);
      }
      if (contract.resumed && requireGoalInteger(metrics, "resume_turns", { positive: true }) < 1) {
        throw new Error(`Goal Mode real API ${scenario} did not record a resume-origin turn`);
      }
    }
    const retryLines = lines.filter((line) => line.startsWith("Goal Mode verifier retry:"));
    if (retryLines.length > 1) {
      throw new Error(`Goal Mode used more than one verifier retry for the whole run: ${retryLines.join(" | ")}`);
    }
    for (const retry of retryLines) {
      if (!/^Goal Mode verifier retry: scenario=(completion|blocked|resume)\b/.test(retry)) {
        throw new Error(`Goal Mode has an invalid verifier retry: ${retry}`);
      }
    }

    const summary = lines.find((line) => line.startsWith("Goal Mode real API e2e verified:"));
    if (!summary) {
      throw new Error(`Goal Mode real API e2e did not report success:\n${output}`);
    }
    const aggregate = parseGoalMetrics(summary, "Goal Mode real API aggregate");
    if (
      aggregate.scenarios !== String(Object.keys(expected).length) ||
      aggregate.stale_continuations !== "0" ||
      aggregate.in_flight_runs !== "0"
    ) {
      throw new Error(`Goal Mode real API aggregate mismatch: ${summary}`);
    }
    console.log(output.trim());
    verified = true;
  } finally {
    if (verified) {
      rmSync(home, { recursive: true, force: true });
    } else {
      console.error(`Goal Mode failure artifacts kept in ${home}`);
    }
  }
}

function parseJsonLines(output, label) {
  return output
    .split(/\r?\n/)
    .filter((line) => line.trim().length > 0)
    .map((line) => {
      try {
        return JSON.parse(line);
      } catch (error) {
        throw new Error(`Unable to parse ${label} JSONL line: ${error.message}\n${line}`);
      }
    });
}

function assertStatus(events, typeField, expectedType, statusPath, label) {
  const completed = events.find((event) => event[typeField] === expectedType);
  if (!completed) {
    throw new Error(`${label} did not emit ${expectedType}`);
  }

  let status = completed;
  for (const key of statusPath) {
    status = status?.[key];
  }
  if (status !== "success") {
    throw new Error(`${label} completed with unexpected status: ${JSON.stringify(completed)}`);
  }
}

function runCli(args) {
  if (args.skipCli) {
    console.log("CLI real API e2e skipped");
    return;
  }

  const output = run(
    args.deepanvilBin,
    [
      "exec",
      "--output-format",
      "jsonl",
      "--no-history",
      "--mode",
      "suggest",
      "--max-budget",
      args.maxBudget,
      `Reply with exactly: ${cliSentinel}`,
    ],
    { env: realApiEnv(args.home, args.key), timeoutMs: args.timeoutMs },
  );
  const events = parseJsonLines(output, "CLI");
  const text = events
    .filter((event) => event.type === "assistant.message.delta")
    .map((event) => event.payload?.text ?? "")
    .join("");

  if (!text.includes(cliSentinel)) {
    throw new Error(`CLI real API e2e missing sentinel ${cliSentinel}:\n${output}`);
  }
  assertStatus(events, "type", "session.completed", ["payload", "status"], "CLI real API e2e");
  console.log(`CLI real API e2e verified: ${cliSentinel}`);
}

function runHistoryReplay(args) {
  if (args.skipCli) {
    console.log("History replay real API e2e skipped");
    return;
  }

  const home = mkdtempSync(path.join(os.tmpdir(), "deepanvil-history-replay-e2e-"));
  try {
    const cwd = path.join(home, "workspace");
    mkdirSync(cwd);
    const fixture = path.join(repoRoot, "tests", "fixtures", "session-history-replay.jsonl");
    const records = parseJsonLines(readFileSync(fixture, "utf8"), "legacy history fixture");
    const meta = records[0];
    meta.cwd = cwd;
    const sessionDir = path.join(home, "sessions", "2026", "07", "11");
    mkdirSync(sessionDir, { recursive: true });
    writeFileSync(
      path.join(sessionDir, `session-2026-07-11T00-00-00-${meta.session_id}.jsonl`),
      `${records.map((record) => JSON.stringify(record)).join("\n")}\n`,
    );
    const sideEffectPath = path.join(cwd, "legacy-missing-tool-call-reexecuted");
    writeRealApiConfig(home);
    const binary = /[/\\]/.test(args.deepanvilBin) ? path.resolve(repoRoot, args.deepanvilBin) : args.deepanvilBin;
    const output = run(
      binary,
      [
        "exec",
        "--output-format",
        "jsonl",
        "--mode",
        "full-auto",
        "--max-budget",
        args.maxBudget,
        "--resume",
        "latest",
        `Do not call tools or retry prior work. Reply with exactly: ${historyReplaySentinel}`,
      ],
      {
        cwd,
        env: realApiEnv(home, args.key),
        timeoutMs: args.timeoutMs,
      },
    );
    const events = parseJsonLines(output, "history replay CLI");
    const text = events
      .filter((event) => event.type === "assistant.message.delta")
      .map((event) => event.payload?.text ?? "")
      .join("");
    if (!text.includes(historyReplaySentinel)) {
      throw new Error(
        `History replay real API e2e missing sentinel ${historyReplaySentinel}:\n${output}`,
      );
    }
    assertStatus(
      events,
      "type",
      "session.completed",
      ["payload", "status"],
      "History replay real API e2e",
    );
    if (existsSync(sideEffectPath)) {
      throw new Error(
        `History replay re-executed missing invocation ${historyReplayCallId}: ${sideEffectPath}`,
      );
    }

    const inspectRequest = JSON.stringify({
      id: "history-replay-items",
      method: "thread/items/list",
      params: {
        threadId: meta.session_id,
        limit: 20,
      },
    });
    const inspectOutput = run(args.deepanvilBin, ["--mode", "server"], {
      env: realApiEnv(home, args.key),
      input: `${inspectRequest}\n`,
      stdio: ["pipe", "pipe", "pipe"],
      timeoutMs: args.timeoutMs,
    });
    const inspectEvents = parseJsonLines(inspectOutput, "history replay thread items");
    const itemsEvent = inspectEvents.find(
      (event) => event.id === "history-replay-items" && event.event === "thread_items_list",
    );
    const repairedItem = itemsEvent?.data?.find?.(
      (entry) => entry.item?.id === historyReplayCallId,
    )?.item;
    if (
      repairedItem?.status !== "indeterminate" ||
      repairedItem?.kind !== "indeterminate" ||
      repairedItem?.terminalSource !== "compatibility_repair"
    ) {
      throw new Error(
        `History replay did not expose repaired terminal ${historyReplayCallId}: ${inspectOutput}`,
      );
    }

    console.log(`History replay real API e2e verified: ${historyReplaySentinel}`);
    console.log(
      `History replay repair verified: ${historyReplayCallId} status=indeterminate terminalSource=compatibility_repair`,
    );
    console.log(`History replay invocation not re-executed: ${historyReplayCallId}`);
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
}

function readStableThreadProjection(args, home, threadId, label) {
  const requests = [
    {
      id: "stable-identity-turns",
      method: "thread/turns/list",
      params: { threadId, limit: 100 },
    },
    {
      id: "stable-identity-items",
      method: "thread/items/list",
      params: { threadId, limit: 100 },
    },
  ];
  const output = run(args.deepanvilBin, ["--mode", "server"], {
    env: realApiEnv(home, args.key),
    input: `${requests.map((request) => JSON.stringify(request)).join("\n")}\n`,
    stdio: ["pipe", "pipe", "pipe"],
    timeoutMs: args.timeoutMs,
  });
  const events = parseJsonLines(output, label);
  const turnsEvent = events.find(
    (event) => event.id === "stable-identity-turns" && event.event === "thread_turns_list",
  );
  const itemsEvent = events.find(
    (event) => event.id === "stable-identity-items" && event.event === "thread_items_list",
  );
  if (!turnsEvent || !itemsEvent) {
    throw new Error(`${label} did not return turn and item projections:\n${output}`);
  }

  const turns = Array.isArray(turnsEvent.data) ? turnsEvent.data : [];
  const itemEntries = Array.isArray(itemsEvent.data) ? itemsEvent.data : [];
  const turnIds = turns.map((turn) => turn.turnId);
  const itemIds = itemEntries.map((entry) => entry.itemId);
  const itemObjects = itemEntries.map((entry) => entry.item);
  const canonicalItems = itemEntries.filter((entry) =>
    ["agent_message", "reasoning", "plan"].includes(entry.item?.type),
  );
  const userItemTurnIds = itemEntries
    .filter((entry) => entry.item?.role === "user")
    .map((entry) => entry.turnId);
  if (
    turnIds.length === 0 ||
    itemIds.length === 0 ||
    turnIds.some((id) => typeof id !== "string" || !id.startsWith("turn_")) ||
    itemIds.some((id) => typeof id !== "string" || !id.startsWith("item_")) ||
    new Set(turnIds).size !== turnIds.length ||
    new Set(itemIds).size !== itemIds.length
  ) {
    throw new Error(
      `${label} did not expose unique typed turn/item ids: ${JSON.stringify({ turnIds, itemIds })}`,
    );
  }
  if (
    !canonicalItems.some((entry) => entry.item?.type === "agent_message") ||
    canonicalItems.some((entry) => entry.item?.id !== entry.itemId)
  ) {
    throw new Error(
      `${label} did not expose canonical completed model item objects: ${JSON.stringify(itemEntries)}`,
    );
  }
  if (
    userItemTurnIds.length !== turnIds.length ||
    turnIds.some(
      (turnId) => userItemTurnIds.filter((userTurnId) => userTurnId === turnId).length !== 1,
    )
  ) {
    throw new Error(
      `${label} did not expose exactly one user item per turn: ${JSON.stringify({ turnIds, userItemTurnIds, itemEntries })}`,
    );
  }
  return { turnIds, itemIds, itemObjects };
}

function assertStablePrefix(before, after, label) {
  if (
    after.length <= before.length ||
    before.some((value, index) => after[index] !== value)
  ) {
    throw new Error(
      `${label} did not preserve the prior identity prefix: ${JSON.stringify({ before, after })}`,
    );
  }
}

function assertStableObjectPrefix(before, after, label) {
  if (
    after.length <= before.length ||
    before.some((value, index) => !isDeepStrictEqual(after[index], value))
  ) {
    throw new Error(
      `${label} did not preserve the prior object prefix: ${JSON.stringify({ before, after })}`,
    );
  }
}

function canonicalAgentMessageIncludes(item, expectedText) {
  return (
    item?.type === "agent_message" &&
    typeof item.id === "string" &&
    item.id.startsWith("item_") &&
    String(item.text ?? "").includes(expectedText)
  );
}

function canonicalAgentMessageEntryIncludes(entry, expectedText) {
  return (
    typeof entry?.itemId === "string" &&
    entry.itemId === entry.item?.id &&
    canonicalAgentMessageIncludes(entry.item, expectedText)
  );
}

function runStableThreadIdentityResume(args) {
  if (args.skipCli || args.skipServer) {
    console.log("Stable thread identity resume real API e2e skipped");
    return;
  }

  const home = mkdtempSync(path.join(os.tmpdir(), "deepanvil-stable-thread-identity-e2e-"));
  const env = realApiEnv(home, args.key);

  try {
    writeRealApiConfig(home);
    const firstOutput = run(
      args.deepanvilBin,
      [
        "exec",
        "--output-format",
        "jsonl",
        "--save-history",
        "--mode",
        "suggest",
        "--max-budget",
        args.maxBudget,
        `Remember this exact token for the next process: ${stableThreadIdentitySentinel}. Reply with exactly: ${stableThreadIdentityReadySentinel}`,
      ],
      { env, timeoutMs: args.timeoutMs },
    );
    const firstEvents = parseJsonLines(firstOutput, "stable identity first process");
    const firstText = firstEvents
      .filter((event) => event.type === "assistant.message.delta")
      .map((event) => event.payload?.text ?? "")
      .join("");
    if (!firstText.includes(stableThreadIdentityReadySentinel)) {
      throw new Error(`Stable identity first process missing ready sentinel:\n${firstOutput}`);
    }
    assertStatus(
      firstEvents,
      "type",
      "session.completed",
      ["payload", "status"],
      "Stable identity first process",
    );

    const threadId = firstEvents.find((event) => event.type === "session.started")?.run_id;
    const firstTurnId = firstEvents.find((event) => event.type === "turn.started")?.payload
      ?.turn_id;
    if (
      typeof threadId !== "string" ||
      threadId.length === 0 ||
      typeof firstTurnId !== "string" ||
      !firstTurnId.startsWith("turn_")
    ) {
      throw new Error(`Stable identity first process did not expose typed identity:\n${firstOutput}`);
    }
    const firstProjection = readStableThreadProjection(
      args,
      home,
      threadId,
      "stable identity first cold projection",
    );
    if (!firstProjection.turnIds.includes(firstTurnId)) {
      throw new Error(
        `Stable identity first turn event was not persisted: ${JSON.stringify({ firstTurnId, firstProjection })}`,
      );
    }

    const resumedOutput = run(
      args.deepanvilBin,
      [
        "exec",
        "--output-format",
        "jsonl",
        "--save-history",
        "--mode",
        "suggest",
        "--max-budget",
        args.maxBudget,
        "--resume",
        threadId,
        "Reply with exactly the token I asked you to remember in the previous process.",
      ],
      { env, timeoutMs: args.timeoutMs },
    );
    const resumedEvents = parseJsonLines(resumedOutput, "stable identity resumed process");
    const resumedText = resumedEvents
      .filter((event) => event.type === "assistant.message.delta")
      .map((event) => event.payload?.text ?? "")
      .join("");
    if (!resumedText.includes(stableThreadIdentitySentinel)) {
      throw new Error(
        `Stable identity resumed process lost DeepSeek context ${stableThreadIdentitySentinel}:\n${resumedOutput}`,
      );
    }
    assertStatus(
      resumedEvents,
      "type",
      "session.completed",
      ["payload", "status"],
      "Stable identity resumed process",
    );
    if (
      resumedEvents.find((event) => event.type === "session.started")?.run_id !== threadId
    ) {
      throw new Error(`Stable identity resumed process changed thread id:\n${resumedOutput}`);
    }
    const resumedTurnId = resumedEvents.find((event) => event.type === "turn.started")
      ?.payload?.turn_id;
    if (
      typeof resumedTurnId !== "string" ||
      !resumedTurnId.startsWith("turn_") ||
      resumedTurnId === firstTurnId
    ) {
      throw new Error(`Stable identity resumed process did not mint a new typed turn id:\n${resumedOutput}`);
    }

    const resumedProjection = readStableThreadProjection(
      args,
      home,
      threadId,
      "stable identity resumed cold projection",
    );
    assertStablePrefix(firstProjection.turnIds, resumedProjection.turnIds, "Stable turn ids");
    assertStablePrefix(firstProjection.itemIds, resumedProjection.itemIds, "Stable item ids");
    assertStableObjectPrefix(
      firstProjection.itemObjects,
      resumedProjection.itemObjects,
      "Stable completed model items",
    );
    if (!resumedProjection.turnIds.includes(resumedTurnId)) {
      throw new Error(
        `Stable identity resumed turn event was not persisted: ${JSON.stringify({ resumedTurnId, resumedProjection })}`,
      );
    }

    console.log(
      `Stable thread identity resume real API e2e verified: ${stableThreadIdentitySentinel}`,
    );
    console.log(
      `Stable completed model item objects preserved: ${firstProjection.itemObjects.length}`,
    );
  } finally {
    rmSync(home, { recursive: true, force: true });
  }
}

function runServerSubmit(args) {
  if (args.skipServer) {
    console.log("Server real API e2e skipped");
    return;
  }

  const request = JSON.stringify({
    id: 101,
    op: "submit",
    prompt: `Reply with exactly: ${serverSentinel}`,
  });
  const output = run(args.deepanvilBin, ["--mode", "server"], {
    env: realApiEnv(args.home, args.key),
    input: `${request}\n`,
    stdio: ["pipe", "pipe", "pipe"],
    timeoutMs: args.timeoutMs,
  });
  const events = parseJsonLines(output, "server");
  const text = events
    .filter((event) => event.event === "message_delta")
    .map((event) => event.text ?? "")
    .join("");

  if (!text.includes(serverSentinel)) {
    throw new Error(`Server real API e2e missing sentinel ${serverSentinel}:\n${output}`);
  }
  assertStatus(events, "event", "turn_completed", ["status"], "Server real API e2e");
  console.log(`Server real API e2e verified: ${serverSentinel}`);
}

async function runServerThread(args, home) {
  const child = spawn(args.deepanvilBin, ["--mode", "server"], {
    cwd: repoRoot,
    detached: true,
    stdio: ["pipe", "pipe", "pipe"],
    env: realApiEnv(home, args.key),
  });

  let stderr = "";
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk) => {
    stderr += chunk;
  });

  let timedOut = false;
  const timeout = setTimeout(() => {
    timedOut = true;
    killProcessGroup(child);
  }, args.timeoutMs);

  const closed = new Promise((resolve, reject) => {
    child.on("error", reject);
    child.on("close", (code, signal) => resolve({ code, signal }));
  });
  let result;

  const stdout = readline.createInterface({ input: child.stdout });
  const iterator = stdout[Symbol.asyncIterator]();
  const events = [];

  const send = (request) => {
    child.stdin.write(`${JSON.stringify(request)}\n`);
  };

  const readNext = async (label) => {
    const result = await iterator.next();
    if (result.done) {
      throw new Error(`${label} ended before expected server event${stderr ? `\nstderr:\n${stderr}` : ""}`);
    }
    try {
      const event = JSON.parse(result.value);
      events.push(event);
      return event;
    } catch (error) {
      throw new Error(`Unable to parse server thread JSONL line: ${error.message}\n${result.value}`);
    }
  };

  const readUntil = async (label, predicate) => {
    for (;;) {
      const event = await readNext(label);
      if (predicate(event)) {
        return event;
      }
    }
  };

  try {
    send({
      id: "server-thread",
      method: "thread/start",
      params: {},
    });
    const threadStarted = await readUntil(
      "server thread/start",
      (event) => event.id === "server-thread" && (event.event === "thread_started" || event.event === "error"),
    );
    if (threadStarted.event === "error") {
      throw new Error(`Server thread/start failed: ${JSON.stringify(threadStarted)}`);
