#!/usr/bin/env node

import { withoutDeepAnvilSettings } from "./source-home.mjs";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, copyFileSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

const repoRoot = path.resolve(import.meta.dirname, "..", "..");
const script = path.join(repoRoot, "scripts", "release", "verify-published.mjs");
const targets = [
  ["darwin-arm64", "aarch64-apple-darwin", "deepanvil", "tar.gz"],
  ["darwin-x64", "x86_64-apple-darwin", "deepanvil", "tar.gz"],
  ["linux-arm64", "aarch64-unknown-linux-gnu", "deepanvil", "tar.gz"],
  ["linux-x64", "x86_64-unknown-linux-gnu", "deepanvil", "tar.gz"],
  ["win32-arm64", "aarch64-pc-windows-msvc", "deepanvil.exe", "zip", ["deepanvil-windows-runner.exe", "deepanvil-windows-sandbox-setup.exe"]],
  ["win32-x64", "x86_64-pc-windows-msvc", "deepanvil.exe", "zip", ["deepanvil-windows-runner.exe", "deepanvil-windows-sandbox-setup.exe"]],
];

function executable(filePath, contents) { writeFileSync(filePath, contents); chmodSync(filePath, 0o755); }
function sha(filePath, algorithm = "sha256", encoding = "hex") { return createHash(algorithm).update(readFileSync(filePath)).digest(encoding); }
function tar(source, destination, entries = ["."]) { execFileSync("tar", ["-C", source, "-czf", destination, ...entries]); }


function exercise(version, t) {
  const tempDir = mkdtempSync(path.join(os.tmpdir(), "deepanvil-verify-published-test-"));
  t.after(() => rmSync(tempDir, { recursive: true, force: true }));
  const fixture = path.join(tempDir, "fixture");
  const releaseDir = path.join(fixture, "release");
  const npmDir = path.join(fixture, "npm");
  const metadataDir = path.join(fixture, "metadata");
  const binDir = path.join(tempDir, "bin");
  for (const dir of [releaseDir, npmDir, metadataDir, binDir]) mkdirSync(dir, { recursive: true });
  const aliases = Object.fromEntries(targets.map(([suffix]) => [`@deepanvil-agent/deepanvil-${suffix}`, `npm:@deepanvil-agent/deepanvil@${version}-${suffix}`]));

  function pack(manifest, packageRoot) {
    writeFileSync(path.join(packageRoot, "package.json"), JSON.stringify(manifest));
    const name = manifest.name.split("/")[1];
    const tarball = path.join(npmDir, `blade-ai-${name}-${manifest.version}.tgz`);
    tar(path.dirname(packageRoot), tarball, ["package"]);
    copyFileSync(tarball, path.join(releaseDir, path.basename(tarball)));
    writeFileSync(path.join(metadataDir, `${name}-${manifest.version}.json`), JSON.stringify({ ...manifest, dist: { integrity: `sha512-${sha(tarball, "sha512", "base64")}` } }));
  }

  for (const [suffix, triple, binaryName, extension, helpers = []] of targets) {
    const contents = new Map([binaryName, ...helpers, "LICENSE"].map((member) => [member, `${member}-${triple}\n`]));
    for (const name of ["deepanvil", "deepanvil"]) {
      const releaseStage = path.join(tempDir, `release-${name}-${suffix}`);
      mkdirSync(releaseStage);
      const members = [];
      for (const [member, content] of contents) {
        const file = member.replace(/^deepanvil/, name);
        executable(path.join(releaseStage, file), content);
        members.push(file);
      }
      const archive = path.join(releaseDir, `${name}-${triple}.${extension}`);
      if (extension === "zip") execFileSync("zip", ["-j", "-q", archive, ...members.map((member) => path.join(releaseStage, member))]);
      else tar(releaseStage, archive, members);
      writeFileSync(`${archive}.sha256`, `${sha(archive)}  ${path.basename(archive)}\n`);
    }
    const packageRoot = path.join(tempDir, `package-${suffix}`, "package");
    const vendorBin = path.join(packageRoot, "vendor", triple, "bin");
    mkdirSync(vendorBin, { recursive: true });
    for (const member of [binaryName, ...helpers]) executable(path.join(vendorBin, member), contents.get(member));
    pack({ name: "@deepanvil-agent/deepanvil", version: `${version}-${suffix}` }, packageRoot);
  }

  for (const name of ["deepanvil", "deepanvil"]) {
    const packageRoot = path.join(tempDir, `package-${name}`, "package");
    mkdirSync(packageRoot, { recursive: true });
    const dependencies = name === "deepanvil" ? { optionalDependencies: aliases } : { dependencies: { "@deepanvil-agent/deepanvil": version } };
    pack({ name: `@deepanvil-agent/${name}`, version, ...dependencies }, packageRoot);
  }

  executable(path.join(binDir, "gh"), `#!/usr/bin/env node
import { appendFileSync, copyFileSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import path from "node:path";
const a = process.argv.slice(2), fixture = process.env.DEEPANVIL_VERIFY_FIXTURE;
if (a[0] === "release" && a[1] === "view") {
  let assets = readdirSync(path.join(fixture, "release")).map(name => ({ name }));
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "missing-asset") assets = assets.filter(a => !a.name.includes("linux-x64.tgz"));
  console.log(JSON.stringify({ tagName: "v${version}", url: "https://example.test", isDraft: false, isPrerelease: ${version.includes("-")} !== (process.env.DEEPANVIL_VERIFY_SCENARIO === "wrong-prerelease"), assets }));
} else if (a[0] === "api") {
  const scenario = process.env.DEEPANVIL_VERIFY_SCENARIO;
  if (a[1].includes("/compare/")) console.log(scenario === "wrong-target" ? "diverged" : scenario === "main-ahead" ? "ahead" : "identical");
  else console.log((scenario === "wrong-target" || scenario === "main-ahead") && a[1].endsWith("/v${version}") ? "tag-sha" : "main-sha");
} else if (a[0] === "release" && a[1] === "download") {
  const out = a[a.indexOf("--dir") + 1];
  for (const name of readdirSync(path.join(fixture, "release"))) copyFileSync(path.join(fixture, "release", name), path.join(out, name));
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "checksum-failure") writeFileSync(path.join(out, "deepanvil-aarch64-apple-darwin.tar.gz.sha256"), "0".repeat(64) + "  bad\\n");
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "wrong-archive-member") {
    const archive = path.join(out, "deepanvil-aarch64-apple-darwin.tar.gz");
    execFileSync("tar", ["-C", ${JSON.stringify(path.join(tempDir, "release-deepanvil-darwin-arm64"))}, "-czf", archive, "LICENSE"]);
    const digest = createHash("sha256").update(readFileSync(archive)).digest("hex");
    writeFileSync(archive + ".sha256", digest + "  " + path.basename(archive) + "\\n");
  }
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "mismatched-npm-asset") appendFileSync(path.join(out, "blade-ai-deepanvil-${version}.tgz"), "different");
} else process.exit(42);
`);
  executable(path.join(binDir, "npm"), `#!/usr/bin/env node
import { chmodSync, copyFileSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
const a = process.argv.slice(2), fixture = process.env.DEEPANVIL_VERIFY_FIXTURE;
if (a[0] === "view") {
  const [, name, version] = a[1].match(/^@blade-ai\\/([^@]+)@(.+)$/);
  const metadata = JSON.parse(readFileSync(path.join(fixture, "metadata", name + "-" + version + ".json")));
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "bad-integrity") metadata.dist.integrity = "sha512-bad";
  // The registry returns object keys by length, then bytes, not in publish order.
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "registry-key-order" && metadata.optionalDependencies) {
    metadata.optionalDependencies = Object.fromEntries(Object.entries(metadata.optionalDependencies).sort(([a], [b]) => a.length - b.length || (a < b ? -1 : 1)));
  }
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "wrong-alias" && metadata.optionalDependencies) {
    metadata.optionalDependencies["@deepanvil-agent/deepanvil-linux-x64"] = "npm:@deepanvil-agent/deepanvil@0.0.0-linux-x64";
  }
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "wrong-pin" && metadata.dependencies) metadata.dependencies["@deepanvil-agent/deepanvil"] = "^" + version;
  process.stdout.write(JSON.stringify(metadata));
} else if (a[0] === "pack") {
  const [, packageName, version] = a[1].match(/^@blade-ai\\/([^@]+)@(.+)$/);
  const out = a[a.indexOf("--pack-destination") + 1];
  const name = "blade-ai-" + packageName + "-" + version + ".tgz";
  copyFileSync(path.join(fixture, "npm", name), path.join(out, name)); console.log(name);
} else if (a[0] === "install") {
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "install-failure") process.exit(44);
  // Right after a publish the registry can still answer ETARGET for a while.
  if (process.env.DEEPANVIL_VERIFY_SCENARIO === "install-lag") {
    const marker = path.join(fixture, "install-attempted");
    try { readFileSync(marker); } catch { writeFileSync(marker, ""); process.exit(45); }
  }
  const [, name, version] = a.at(-1).match(/^@blade-ai\\/([^@]+)@(.+)$/);
  const cwd = process.cwd();
  const packageDir = path.join(cwd, "node_modules", "@blade-ai", name), binDir = path.join(cwd, "node_modules", ".bin");
  mkdirSync(packageDir, { recursive: true }); mkdirSync(binDir, { recursive: true });
  writeFileSync(path.join(packageDir, "package.json"), JSON.stringify({ name: "@deepanvil-agent/" + name, version }));
  const binary = process.env.DEEPANVIL_VERIFY_SCENARIO === "wrong-bin" ? "deepanvil" : "deepanvil";
  const bin = path.join(binDir, name); writeFileSync(bin, "#!/bin/sh\\necho " + binary + " " + version + "\\n"); chmodSync(bin, 0o755);
} else process.exit(43);
`);

  function invoke(scenario = "ok", retries = 1) {
    try {
      const output = execFileSync(process.execPath, [script, "--version", version, "--repo", "Chuanhui-Zheng/Chuanhui Zheng", "--retries", String(retries), "--retry-delay-ms", "0"], {
        cwd: repoRoot,
        env: { ...withoutDeepAnvilSettings(), PATH: `${binDir}${path.delimiter}${process.env.PATH}`, DEEPANVIL_VERIFY_FIXTURE: fixture, DEEPANVIL_VERIFY_SCENARIO: scenario },
        encoding: "utf8",
        stdio: ["ignore", "pipe", "pipe"],
      });
      return { ok: true, output };
    } catch (error) { return { ok: false, output: `${error.stdout ?? ""}${error.stderr ?? ""}` }; }
  }
  const success = invoke();
  if (!success.ok || !success.output.includes("Published release verified")) throw new Error(`positive verification failed: ${success.output}`);
  const reordered = invoke("registry-key-order");
  if (!reordered.ok || !reordered.output.includes("Published release verified")) throw new Error(`registry key order was rejected: ${reordered.output}`);
  // Main may gain commits after the tag, before the check runs or is rerun.
  const mainAhead = invoke("main-ahead");
  if (!mainAhead.ok || !mainAhead.output.includes("Published release verified")) throw new Error(`a commit on main after the tag was rejected: ${mainAhead.output}`);
  const lagged = invoke("install-lag", 2);
  if (!lagged.ok || !lagged.output.includes("Published release verified")) throw new Error(`a clean install was not retried while the registry caught up: ${lagged.output}`);
  for (const [scenario, expected] of [
    ["missing-asset", "missing asset"],
    ["wrong-target", "not in the history of main"],
    ["checksum-failure", "Checksum failure"],
    ["wrong-archive-member", "DeepAnvil/DeepAnvil archive member mismatch"],
    ["mismatched-npm-asset", "GitHub/npm tarball mismatch"],
    ["bad-integrity", "registry integrity mismatch"],
    ["wrong-prerelease", "wrong tag, draft, or prerelease state"],
    ["wrong-pin", "wrong DeepAnvil dependency pin"],
    ["wrong-bin", "Unexpected deepanvil version"],
    ["wrong-alias", "wrong optional-dependency aliases"],
    ["install-failure", "Command failed"],
  ]) {
    const result = invoke(scenario);
    if (result.ok || !result.output.includes(expected)) throw new Error(`${scenario} was not rejected: ${result.output}`);
  }
}

for (const version of ["0.6.1-rc.1", "0.6.1"]) {
  test(`verify-published release scenarios for ${version}`, (t) => exercise(version, t));
}
