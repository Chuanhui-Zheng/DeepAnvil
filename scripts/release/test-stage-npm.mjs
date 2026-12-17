#!/usr/bin/env node

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";

const repoRoot = path.resolve(import.meta.dirname, "..", "..");
const cargoToml = readFileSync(path.join(repoRoot, "Cargo.toml"), "utf8");
const VERSION = cargoToml.match(/^version\s*=\s*"([^"]+)"/m)?.[1];
if (!VERSION) {
  throw new Error("Unable to read root package version from Cargo.toml");
}

const TARGETS = [
  ["deepanvil-darwin-arm64", "aarch64-apple-darwin", "darwin-arm64"],
  ["deepanvil-darwin-x64", "x86_64-apple-darwin", "darwin-x64"],
  ["deepanvil-linux-arm64", "aarch64-unknown-linux-gnu", "linux-arm64"],
  ["deepanvil-linux-x64", "x86_64-unknown-linux-gnu", "linux-x64"],
  ["deepanvil-win32-arm64", "aarch64-pc-windows-msvc", "win32-arm64", "deepanvil.exe", "zip", ["deepanvil-windows-runner.exe", "deepanvil-windows-sandbox-setup.exe"]],
  ["deepanvil-win32-x64", "x86_64-pc-windows-msvc", "win32-x64", "deepanvil.exe", "zip", ["deepanvil-windows-runner.exe", "deepanvil-windows-sandbox-setup.exe"]]
];
const HOMEPAGE = "https://chuanhui-zheng.github.io/DeepAnvil/";

function readJson(filePath) {
  return JSON.parse(readFileSync(filePath, "utf8"));
}

function assertEqual(actual, expected, message) {
  if (actual !== expected) {
    throw new Error(`${message}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
  }
}

function assertExists(filePath) {
  if (!existsSync(filePath)) {
    throw new Error(`Expected file to exist: ${filePath}`);
  }
}

function writeFakeBinary(filePath) {
  mkdirSync(path.dirname(filePath), { recursive: true });
  writeFileSync(filePath, `#!/bin/sh\necho deepanvil ${VERSION}\n`);
  chmodSync(filePath, 0o755);
}

function writeArtifactSet(artifactsDir, triple, binaryName = "deepanvil", archiveExtension = "tar.gz", helpers = []) {
  const packageDir = path.join(artifactsDir, `deepanvil-${triple}`);
  const binary = path.join(packageDir, binaryName);
  writeFakeBinary(binary);
  for (const helper of helpers) writeFakeBinary(path.join(packageDir, helper));
  const archive = path.join(artifactsDir, `deepanvil-${triple}.${archiveExtension}`);
  if (archiveExtension === "zip") {
    execFileSync("zip", ["-j", "-q", archive, binary, ...helpers.map((helper) => path.join(packageDir, helper))]);
  } else {
    execFileSync("tar", ["-C", packageDir, "-czf", archive, binaryName]);
  }
  const digest = createHash("sha256").update(readFileSync(archive)).digest("hex");
  writeFileSync(`${archive}.sha256`, `${digest}  ${path.basename(archive)}\n`);
}

const tempDir = mkdtempSync(path.join(os.tmpdir(), "deepanvil-stage-test-"));

try {
  const artifactsDir = path.join(tempDir, "artifacts");
  const outDir = path.join(tempDir, "npm");
  for (const [, triple, , binaryName, archiveExtension, helpers] of TARGETS) {
    writeArtifactSet(artifactsDir, triple, binaryName, archiveExtension, helpers);
  }

  execFileSync(
    "node",
    [
      path.join(repoRoot, "scripts", "release", "stage-npm.mjs"),
      "--version",
      VERSION,
      "--artifacts-dir",
      artifactsDir,
      "--out-dir",
      outDir,
      "--pack"
    ],
    { cwd: repoRoot, stdio: "pipe" }
  );

  const tarballs = path.join(outDir, "tarballs");
  const expectedTarballs = [
    `blade-ai-deepanvil-${VERSION}.tgz`,
    `blade-ai-deepanvil-${VERSION}.tgz`,
    ...TARGETS.map(([, , suffix]) => `blade-ai-deepanvil-${VERSION}-${suffix}.tgz`),
  ];
  assertEqual(JSON.stringify(readdirSync(tarballs).sort()), JSON.stringify(expectedTarballs.sort()), "staged tarball set");
  const bridge = JSON.parse(execFileSync("tar", ["-xOf", path.join(tarballs, `blade-ai-deepanvil-${VERSION}.tgz`), "package/package.json"], { encoding: "utf8" }));
  assertEqual(bridge.dependencies?.["@deepanvil-agent/deepanvil"], VERSION, "bridge's exact DeepAnvil pin");

  for (const [aliasDir, triple, suffix, binaryName = "deepanvil", , helpers = []] of TARGETS) {
    const packageJson = readJson(path.join(outDir, "stage", aliasDir, "package.json"));
    assertEqual(packageJson.name, "@deepanvil-agent/deepanvil", `${aliasDir} package name`);
    assertEqual(packageJson.version, `${VERSION}-${suffix}`, `${aliasDir} package version`);
    assertEqual(packageJson.homepage, HOMEPAGE, `${aliasDir} homepage`);
    assertExists(path.join(outDir, "stage", aliasDir, "vendor", triple, "bin", binaryName));
    for (const helper of helpers) assertExists(path.join(outDir, "stage", aliasDir, "vendor", triple, "bin", helper));
    assertExists(path.join(outDir, "tarballs", `blade-ai-deepanvil-${VERSION}-${suffix}.tgz`));
  }

  const mainPackage = readJson(path.join(outDir, "stage", "deepanvil", "package.json"));
  assertEqual(mainPackage.name, "@deepanvil-agent/deepanvil", "main package name");
  assertEqual(mainPackage.version, VERSION, "main package version");
  assertEqual(mainPackage.homepage, HOMEPAGE, "main package homepage");

  const expectedOptionalDependencies = Object.fromEntries(
    TARGETS.map(([aliasDir, , suffix]) => [
      `@deepanvil-agent/${aliasDir}`,
      `npm:@deepanvil-agent/deepanvil@${VERSION}-${suffix}`
    ])
  );
  assertEqual(
    JSON.stringify(mainPackage.optionalDependencies),
    JSON.stringify(expectedOptionalDependencies),
    "main package optionalDependencies"
  );

  assertExists(path.join(outDir, "tarballs", `blade-ai-deepanvil-${VERSION}.tgz`));

  const stageScript = path.join(repoRoot, "scripts", "release", "stage-npm.mjs");
  const expectFailure = (label, mutate, expected) => {
    const [, triple, , binaryName = "deepanvil", archiveExtension = "tar.gz"] = TARGETS[0];
    writeArtifactSet(artifactsDir, triple, binaryName, archiveExtension, TARGETS[0][5]);
    mutate(triple, binaryName, archiveExtension);
    try {
      execFileSync("node", [stageScript, "--version", VERSION, "--artifacts-dir", artifactsDir, "--out-dir", path.join(tempDir, label)], {
        cwd: repoRoot,
        encoding: "utf8",
        stdio: ["ignore", "pipe", "pipe"],
      });
      throw new Error(`stage-npm accepted ${label}`);
    } catch (error) {
      if (error.message === `stage-npm accepted ${label}`) throw error;
      const output = `${error.stdout ?? ""}${error.stderr ?? ""}`;
      if (!output.includes(expected)) throw new Error(`${label} missing ${expected}: ${output}`);
    }
  };
  expectFailure("missing-checksum", (triple, _binary, extension) => rmSync(path.join(artifactsDir, `deepanvil-${triple}.${extension}.sha256`)), "Missing checksum artifact");
  expectFailure("bad-checksum", (triple, _binary, extension) => writeFileSync(path.join(artifactsDir, `deepanvil-${triple}.${extension}.sha256`), `${"0".repeat(64)}  bad\n`), "Checksum mismatch");
  expectFailure("binary-mismatch", (triple, binary) => writeFileSync(path.join(artifactsDir, `deepanvil-${triple}`, binary), "different"), "Package/archive binary mismatch");
  console.log("stage-npm alias distribution ok");
} finally {
  rmSync(tempDir, { recursive: true, force: true });
}
