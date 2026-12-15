#!/usr/bin/env node

import { withoutDeepAnvilSettings } from "./source-home.mjs";
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";

const TARGETS = {
  "darwin:arm64": "deepanvil-darwin-arm64",
  "darwin:x64": "deepanvil-darwin-x64",
  "linux:arm64": "deepanvil-linux-arm64",
  "linux:x64": "deepanvil-linux-x64"
};

function parseArgs(argv) {
  const args = {
    version: null,
    stageDir: null,
    tarballsDir: null
  };

  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === "--version") {
      args.version = argv[++index];
    } else if (arg === "--stage-dir") {
      args.stageDir = path.resolve(argv[++index]);
    } else if (arg === "--tarballs-dir") {
      args.tarballsDir = path.resolve(argv[++index]);
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }

  if (!args.version) {
    throw new Error("Missing --version");
  }
  if (!args.stageDir) {
    throw new Error("Missing --stage-dir");
  }
  return args;
}

function readJson(filePath) {
  return JSON.parse(readFileSync(filePath, "utf8"));
}

function ensurePackageExists(dir, label) {
  if (!existsSync(dir)) {
    throw new Error(`Missing staged ${label} package at ${dir}`);
  }
}

function packageTarballPath(packageName, version, tarballsDir) {
  const fileName = `${packageName.replace(/^@/, "").replace("/", "-")}-${version}.tgz`;
  const tarball = path.join(tarballsDir, fileName);
  if (!existsSync(tarball)) {
    throw new Error(`Missing packed tarball for ${packageName} at ${tarball}`);
  }
  return tarball;
}

// Check the environment at the native process boundary while still launching
// the real binary from the staged platform tarball.
const bridgeProbe = `data:text/javascript,${encodeURIComponent(`
  import assert from "node:assert/strict";
  import childProcess from "node:child_process";
  import { syncBuiltinESMExports } from "node:module";
  const spawn = childProcess.spawn;
  childProcess.spawn = (file, args, options) => {
    assert.equal(options.env.DEEPANVIL_INVOKED_AS, "deepanvil");
    assert.equal(options.env.DEEPANVIL_NPM_BRIDGE, "1");
    const child = spawn(file, args, options);
    console.error("DeepAnvil bridge markers verified");
    return child;
  };
  syncBuiltinESMExports();
`)}`;

function smoke(bin, version, cwd, env) {
  const args = ["--preserve-symlinks-main"];
  if (bin === "deepanvil") args.push("--import", bridgeProbe);
  args.push(path.join(cwd, "node_modules", ".bin", bin), "--version");
  const result = spawnSync(process.execPath, args, { cwd, env, encoding: "utf8" });
  if (result.error) throw result.error;
  if (result.status !== 0) {
    throw new Error(`${bin} --version failed (${result.status ?? result.signal}): ${result.stderr}`);
  }
  const output = result.stdout.trim();
  if (output !== `deepanvil ${version}`) {
    throw new Error(`Unexpected installed ${bin} version output: ${output}`);
  }
  if (bin === "deepanvil" && !result.stderr.split(/\r?\n/).includes("DeepAnvil bridge markers verified")) {
    throw new Error("The DeepAnvil bridge did not start the DeepAnvil binary with both launch markers");
  }
  if (result.stderr) process.stderr.write(result.stderr);
  console.log(`${bin} --version: ${output}`);
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  const targetKey = `${process.platform}:${process.arch}`;
  const targetPackage = TARGETS[targetKey];
  if (!targetPackage) throw new Error(`Unsupported platform: ${targetKey}`);

  const dependencies = Object.fromEntries(["deepanvil", "deepanvil", targetPackage].map((name) => {
    const dir = path.join(args.stageDir, name);
    ensurePackageExists(dir, name);
    const manifest = readJson(path.join(dir, "package.json"));
    const source = args.tarballsDir
      ? packageTarballPath(manifest.name, manifest.version, args.tarballsDir)
      : dir;
    return [`@deepanvil-agent/${name}`, `file:${source}`];
  }));
  const tempDir = mkdtempSync(path.join(os.tmpdir(), "deepanvil-npm-smoke-"));
  try {
    const env = {
      ...withoutDeepAnvilSettings(),
      npm_config_prefix: tempDir,
      npm_config_cache: path.join(tempDir, "npm-cache"),
      npm_config_registry: "http://127.0.0.1:1/",
    };
    delete env.NODE_OPTIONS;
    delete env.DEEPANVIL_INVOKED_AS;
    delete env.DEEPANVIL_NPM_BRIDGE;
    writeFileSync(path.join(tempDir, "package.json"), JSON.stringify({ private: true, dependencies }));
    execFileSync("npm", ["install", "--offline", "--install-links", "--ignore-scripts", "--no-audit", "--no-global"], {
      cwd: tempDir, env, stdio: "inherit"
    });
    smoke("deepanvil", args.version, tempDir, env);
    smoke("deepanvil", args.version, tempDir, env);
  } finally {
    rmSync(tempDir, { recursive: true, force: true });
  }
}

main();
