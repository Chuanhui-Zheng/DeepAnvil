import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { execFileSync, spawn, spawnSync } from "node:child_process";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readlinkSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import { once } from "node:events";
import test from "node:test";

const root = path.resolve(import.meta.dirname, "..");
const installScript = path.join(root, "install.sh");
function detectTarget() {
  const kernel = execFileSync("uname", ["-s"], { encoding: "utf8" }).trim();
  const machine = execFileSync("uname", ["-m"], { encoding: "utf8" }).trim();
  const osPart = { Darwin: "apple-darwin", Linux: "unknown-linux-gnu" }[kernel];
  const archPart = { arm64: "aarch64", aarch64: "aarch64", x86_64: "x86_64", amd64: "x86_64" }[machine];
  assert.ok(osPart, `unsupported operating system: ${kernel}`);
  assert.ok(archPart, `unsupported architecture: ${machine}`);
  return `${archPart}-${osPart}`;
}
const version = "v0.6.0";

function findCommand(command) {
  const resolved = execFileSync("/bin/sh", ["-c", 'command -v "$1" || :', "sh", command], { encoding: "utf8" }).trim();
  return resolved && path.resolve(resolved);
}

function archiveFixture(directory, binary, filename) {
  const stage = path.join(directory, `${binary}-stage`);
  mkdirSync(stage, { recursive: true });
  writeFileSync(path.join(stage, binary), `#!/bin/sh\nprintf '%s\\n' '${binary} 0.6.0'\n`);
  chmodSync(path.join(stage, binary), 0o755);
  writeFileSync(path.join(stage, "LICENSE"), "fixture\n");
  const archive = path.join(directory, filename);
  const result = spawnSync("tar", ["-C", stage, "-czf", archive, binary, "LICENSE"], {
    encoding: "utf8",
  });
  assert.equal(result.status, 0, result.stderr);
  const digest = createHash("sha256").update(readFileSync(archive)).digest("hex");
  writeFileSync(`${archive}.sha256`, `${digest}  ${filename}\n`);
}

function writeWrapper(directory, tool) {
  const wrapper = path.join(directory, tool);
  writeFileSync(
    wrapper,
    `#!/bin/sh
set -eu
for argument do
  case "$argument" in
    https://github.com/*) argument="$DEEPANVIL_TEST_SERVER\${argument#https://github.com}" ;;
  esac
  set -- "$@" "$argument"
  shift
done
# Avoid retrying a deliberately broken response in this fixture.
exec "$DEEPANVIL_TEST_DOWNLOADER" ${tool === "wget" ? "--tries=1" : ""} "$@"
`,
  );
  chmodSync(wrapper, 0o755);
}

function makeSystemPath(directory) {
  mkdirSync(directory, { recursive: true });
  const commands = ["uname", "tar", "gzip", "awk", "mktemp", "shasum", "sha256sum", "mkdir", "rm", "cp", "chmod", "ln", "mv", "cat"];
  for (const command of commands) {
    const source = findCommand(command);
    if (source) symlinkSync(source, path.join(directory, command));
  }
}

async function startServer(fixtureDir, mode, target, releasePath, repo) {
  const requests = [];
  const server = createServer((request, response) => {
    requests.push(request.url);
    const requestPath = request.url ?? "/";
    const deepanvilArchive = `/${repo}/releases/${releasePath}/deepanvil-${target}.tar.gz`;
    const deepanvilChecksum = `${deepanvilArchive}.sha256`;
    const deepanvilArchive = `/${repo}/releases/${releasePath}/deepanvil-${target}.tar.gz`;
    const deepanvilChecksum = `${deepanvilArchive}.sha256`;
    let status = 404;
    let file;
    if (requestPath === deepanvilArchive || requestPath === deepanvilChecksum) {
      status = mode === "404" || mode === "both-404" ? 404 : mode === "500" ? 500 : 200;
      file = requestPath === deepanvilArchive ? `deepanvil-${target}.tar.gz` : `deepanvil-${target}.tar.gz.sha256`;
    } else if (requestPath === deepanvilArchive || requestPath === deepanvilChecksum) {
      status = mode === "both-404" ? 404 : 200;
      file = requestPath === deepanvilArchive ? `deepanvil-${target}.tar.gz` : `deepanvil-${target}.tar.gz.sha256`;
    }
    if (status !== 200 || !file) {
      response.writeHead(status);
      response.end("error");
      return;
    }
    if (mode === "truncated" && requestPath === deepanvilChecksum) {
      response.writeHead(200, { "content-length": 100 });
      response.end("partial");
      return;
    }
    response.writeHead(200, { "content-type": "application/octet-stream" });
    response.end(mode === "wrong-checksum" && requestPath === deepanvilChecksum
      ? `${"0".repeat(64)}  ${file}\n`
      : readFileSync(path.join(fixtureDir, file)));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address === "object");
  return { server, requests, base: `http://127.0.0.1:${address.port}` };
}

function runInstall({ wrapperDir, systemDir, home, installDir, base, toolPath, extraEnv = {} }) {
  const pathValue = `${wrapperDir}:${systemDir}:${installDir}`;
  return new Promise((resolve, reject) => {
    const child = spawn("/bin/sh", [installScript], {
      cwd: root,
      env: {
        HOME: home,
        // Keep installer downloads inside the fixture cleanup boundary.
        TMPDIR: path.dirname(home),
        INSTALL_DIR: installDir,
        DEEPANVIL_VERSION: version,
        DEEPANVIL_NON_INTERACTIVE: "1",
        PATH: pathValue,
        DEEPANVIL_TEST_SERVER: base,
        DEEPANVIL_TEST_DOWNLOADER: toolPath,
        ...extraEnv,
      },
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", reject);
    child.on("close", (status, signal) => resolve({ status, signal, stdout, stderr, output: `${stdout}${stderr}` }));
  });
}

function assertInstalled(directory, name) {
  const binary = path.join(directory, name);
  assert.equal(existsSync(binary), true, `${name} was not installed`);
  assert.match(readFileSync(binary, "utf8"), new RegExp(`${name} 0\\.6\\.0`));
}

function writeVersion(binary, versionLine) {
  writeFileSync(binary, `#!/bin/sh\nprintf '%s\\n' '${versionLine}'\n`, { mode: 0o755 });
}

function assertAlias(result, alias, installDir) {
  assert.equal(result.status, 0, result.output);
  assertInstalled(installDir, "deepanvil");
  assert.equal(readlinkSync(alias), "deepanvil", "upgrade must replace or refresh deepanvil with a relative alias");
  assert.equal(realpathSync(alias), realpathSync(path.join(installDir, "deepanvil")));
  assert.ok(result.stdout.split("\n").some((line) => line.includes(alias) && line.includes("DEEPANVIL_NO_DEEPANVIL_ALIAS=1")),
    "alias creation must report its path and opt-out on the same line");
}

function assertOlderDeepAnvilNotice(result, binary, versionLine) {
  assert.ok(result.stdout.split("\n").some((line) => line.includes("still runs older DeepAnvil") &&
    line.includes(binary) && line.includes(versionLine)), "notice must report the older DeepAnvil path and exact version");
}

async function runCases(t, tool, target) {
  const toolPath = findCommand(tool);
  if (tool === "curl") assert.ok(toolPath, "curl is required for the installer contract");
  const scenarios = [
    "fresh install creates no deepanvil alias",
    "404 falls back to the legacy deepanvil archive",
    "500 stops without requesting the legacy archive",
    "connection refused stops without installing anything",
    "DeepAnvil 0.5 in INSTALL_DIR is replaced by the alias",
    "reinstall refreshes an existing alias",
    "foreign deepanvil in INSTALL_DIR is left alone despite a PATH upgrade",
    "deepanvil directory is kept with a warning",
    "DeepAnvil 0.5 elsewhere on PATH creates an alias and a notice",
    "DEEPANVIL_NO_DEEPANVIL_ALIAS leaves DeepAnvil 0.4 on PATH with a notice",
    "DEEPANVIL_NO_DEEPANVIL_ALIAS keeps DeepAnvil 0.5 in INSTALL_DIR with a notice",
    "blank DeepAnvil overrides fall back to DeepAnvil overrides",
    "blank DeepAnvil overrides fall back to defaults",
    "truncated 200 checksum is a download failure",
    "wrong checksum fails before installing anything",
    "both archives returning 404 reports the version and filenames",
  ];
  for (const scenario of scenarios) {
    await t.test(`${tool}: ${scenario}`, { skip: !toolPath && "wget is not installed" }, async () => {
      const testDir = realpathSync(mkdtempSync(path.join(os.tmpdir(), `install-${tool}-`)));
      let serverInfo;
      try {
        const fixtureDir = path.join(testDir, "fixtures");
        const wrapperDir = path.join(testDir, "bin");
        const systemDir = path.join(testDir, "system");
        const home = path.join(testDir, "home");
        const installDir = path.join(testDir, "install");
        mkdirSync(fixtureDir, { recursive: true });
        mkdirSync(wrapperDir, { recursive: true });
        makeSystemPath(systemDir);
        mkdirSync(home, { recursive: true });
        mkdirSync(installDir, { recursive: true });
        archiveFixture(fixtureDir, "deepanvil", `deepanvil-${target}.tar.gz`);
        archiveFixture(fixtureDir, "deepanvil", `deepanvil-${target}.tar.gz`);
        const mode = scenario.startsWith("both archives") ? "both-404"
          : scenario.startsWith("wrong checksum") ? "wrong-checksum"
          : scenario.match(/404|500|truncated/)?.[0] ?? "200";
        const legacyOverrides = scenario.startsWith("blank DeepAnvil");
        const repo = legacyOverrides ? "fixture/legacy" : "Chuanhui-Zheng/deepanvil";
        const releasePath = scenario.startsWith("blank DeepAnvil") ? "latest/download" : `download/${version}`;
        serverInfo = scenario.includes("connection refused") ? null : await startServer(fixtureDir, mode, target, releasePath, repo);
        const base = serverInfo?.base ?? "http://127.0.0.1:1";
        writeWrapper(wrapperDir, tool);
        const alias = path.join(installDir, "deepanvil");
        const pathDeepAnvil = path.join(wrapperDir, "deepanvil");
        const pathVersion = scenario.includes("DeepAnvil 0.4") ? "deepanvil 0.4.31" : "deepanvil 0.5.34";
        const foreignVersion = "Screen reader 46\ndeepanvil 0.5.34";
        const deepanvilInInstallDir = scenario.includes("DeepAnvil 0.5 in INSTALL_DIR");
        if (deepanvilInInstallDir) writeVersion(alias, pathVersion);
        if (scenario.startsWith("reinstall")) symlinkSync(path.join(installDir, "deepanvil"), alias);
        if (scenario.startsWith("foreign deepanvil")) writeVersion(alias, foreignVersion);
        if (scenario.startsWith("deepanvil directory")) mkdirSync(alias);
        if (scenario.includes("on PATH") || scenario.includes("a PATH upgrade")) writeVersion(pathDeepAnvil, pathVersion);
        const extraEnv = {};
        if (scenario.includes("NO_DEEPANVIL")) {
          extraEnv.DEEPANVIL_NO_DEEPANVIL_ALIAS = "1";
        }
        if (legacyOverrides) {
          Object.assign(extraEnv, { DEEPANVIL_REPO: "", DEEPANVIL_VERSION: "", DEEPANVIL_REPO: repo, DEEPANVIL_VERSION: version });
        }
        if (scenario.includes("blank DeepAnvil")) {
          Object.assign(extraEnv, { DEEPANVIL_VERSION: undefined, DEEPANVIL_REPO: "", DEEPANVIL_VERSION: "" });
        }
        const result = await runInstall({
          wrapperDir,
          systemDir,
          home,
          installDir,
          base,
          toolPath,
          extraEnv,
        });
        if (scenario.startsWith("fresh install") || scenario.startsWith("blank")) {
          assert.equal(result.status, 0, `blank overrides and fresh installs must download DeepAnvil\n${result.output}`);
          assertInstalled(installDir, "deepanvil");
          assert.equal(existsSync(alias), false, "fresh install must leave deepanvil absent");
        } else if (scenario.startsWith("DeepAnvil 0.5 in") || scenario.startsWith("reinstall")) {
          assertAlias(result, alias, installDir);
          assert.doesNotMatch(result.stdout, /still runs older DeepAnvil/, "a DeepAnvil alias must not be reported as older DeepAnvil");
        } else if (scenario.startsWith("both archives")) {
          assert.notEqual(result.status, 0, "two missing archives must fail the install");
          assert.ok(serverInfo.requests.some((request) => request.endsWith(`/deepanvil-${target}.tar.gz`)), "both archives must be requested");
          assert.ok(result.stderr.split("\n").some((line) =>
            [version, `deepanvil-${target}.tar.gz`, `deepanvil-${target}.tar.gz`].every((value) => line.includes(value))),
            "the missing-release error must name the requested version and both archives");
          assert.equal(existsSync(alias) || existsSync(path.join(installDir, "deepanvil")), false, "missing archives must leave the install unchanged");
        } else if (scenario.startsWith("404")) {
          assert.equal(result.status, 0, result.output);
          assertInstalled(installDir, "deepanvil");
          assert.equal(result.stderr, "");
          assert.equal(existsSync(path.join(installDir, "deepanvil")), false);
          assert.ok(serverInfo.requests.some((request) => request?.endsWith(`/deepanvil-${target}.tar.gz`)));
        } else if (scenario.includes("500")) {
          assert.notEqual(result.status, 0, result.output);
          assert.equal(existsSync(path.join(installDir, "deepanvil")), false);
          assert.equal(existsSync(path.join(installDir, "deepanvil")), false);
          assert.equal(serverInfo.requests.some((request) => request?.endsWith(`/deepanvil-${target}.tar.gz`)), false);
          assert.match(result.output, /500|HTTP/);
          if (tool === "wget") assert.match(result.stderr, /HTTP\/1\.[01] 500/);
        } else if (scenario.includes("connection refused")) {
          assert.notEqual(result.status, 0, result.output);
          assert.equal(existsSync(path.join(installDir, "deepanvil")), false);
          assert.equal(existsSync(path.join(installDir, "deepanvil")), false);
        } else if (scenario.startsWith("foreign deepanvil")) {
          assert.equal(result.status, 0, result.output);
          assertInstalled(installDir, "deepanvil");
          assert.equal(execFileSync(alias, ["--version"], { encoding: "utf8" }).trim(), foreignVersion,
            "a foreign deepanvil must be preserved when only a later version line resembles DeepAnvil");
          assert.ok(result.stdout.includes(`Left existing command at ${alias} in place.`), "the installer must report leaving a foreign deepanvil alone");
          assertOlderDeepAnvilNotice(result, pathDeepAnvil, pathVersion);
        } else if (scenario.startsWith("deepanvil directory")) {
          assert.equal(result.status, 0, result.output);
          assertInstalled(installDir, "deepanvil");
          assert.equal(existsSync(path.join(installDir, "deepanvil")), true);
          assert.equal(realpathSync(path.join(installDir, "deepanvil")), path.join(installDir, "deepanvil"));
          assert.ok(result.stdout.includes(`Left existing command at ${alias} in place.`), "the installer must report leaving an deepanvil directory alone");
        } else if (scenario.startsWith("DeepAnvil 0.5 elsewhere")) {
          assertAlias(result, alias, installDir);
          assertOlderDeepAnvilNotice(result, pathDeepAnvil, pathVersion);
        } else if (scenario.includes("NO_DEEPANVIL")) {
          assert.equal(result.status, 0, result.output);
          assertInstalled(installDir, "deepanvil");
          assert.equal(existsSync(alias), deepanvilInInstallDir, "the opt-out must preserve the prior state of the alias path");
          const oldDeepAnvil = deepanvilInInstallDir ? alias : pathDeepAnvil;
          assert.equal(execFileSync(oldDeepAnvil, ["--version"], { encoding: "utf8" }).trim(), pathVersion,
            "the opt-out must leave the old DeepAnvil executable in place");
          assertOlderDeepAnvilNotice(result, oldDeepAnvil, pathVersion);
        } else if (scenario.includes("truncated")) {
          assert.notEqual(result.status, 0);
          assert.match(result.stderr, /download failed.*\.sha256/);
          assert.doesNotMatch(result.stderr, /checksum mismatch/);
        } else if (scenario.startsWith("wrong checksum")) {
          assert.notEqual(result.status, 0, "a wrong checksum must stop the install");
          assert.match(result.stderr, /checksum mismatch for deepanvil-.*\.tar\.gz/, "a wrong checksum must identify the rejected archive");
          assert.equal(existsSync(alias) || existsSync(path.join(installDir, "deepanvil")), false, "a rejected archive must leave the install unchanged");
        }
      } finally {
        serverInfo?.server.closeAllConnections?.();
        serverInfo?.server.close();
        rmSync(testDir, { recursive: true, force: true });
      }
    });
  }
}

test("install.sh HTTP fallback contract", { skip: process.platform === "win32" }, async (t) => {
  const target = detectTarget();
  await runCases(t, "curl", target);
  await runCases(t, "wget", target);
});
