import { withoutDeepAnvilSettings } from "./source-home.mjs";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { cpSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

const root = path.resolve(import.meta.dirname, "../..");
const targets = {
  "darwin:arm64": ["darwin-arm64", "aarch64-apple-darwin"],
  "darwin:x64": ["darwin-x64", "x86_64-apple-darwin"],
  "linux:arm64": ["linux-arm64", "aarch64-unknown-linux-gnu"],
  "linux:x64": ["linux-x64", "x86_64-unknown-linux-gnu"],
};
const target = targets[`${process.platform}:${process.arch}`];

test("offline smoke installs the staged DeepAnvil and DeepAnvil tarballs and runs the native launcher", { skip: !target }, (t) => {
  const [suffix, triple] = target;
  const temp = mkdtempSync(path.join(os.tmpdir(), "deepanvil-smoke-fixture-"));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const stage = path.join(temp, "stage");
  const tarballs = path.join(temp, "tarballs");
  mkdirSync(stage);
  mkdirSync(tarballs);
  const env = {
    ...withoutDeepAnvilSettings(),
    npm_config_prefix: temp,
    npm_config_cache: path.join(temp, "npm-cache"),
    npm_config_offline: "true",
    npm_config_registry: "http://127.0.0.1:1/",
  };
  delete env.NODE_OPTIONS;
  const version = "1.2.3";
  for (const name of ["deepanvil", "deepanvil", `deepanvil-${suffix}`]) {
    const dir = path.join(stage, name);
    const manifest = { name: `@deepanvil-agent/${name}`, version, type: "module" };
    mkdirSync(dir);
    if (name === "deepanvil") {
      manifest.bin = { deepanvil: "bin/deepanvil.js" };
      manifest.optionalDependencies = { [`@deepanvil-agent/deepanvil-${suffix}`]: `npm:@deepanvil-agent/deepanvil@${version}-${suffix}` };
      cpSync(path.join(root, "npm/deepanvil/bin"), path.join(dir, "bin"), { recursive: true });
    } else if (name === "deepanvil") {
      manifest.bin = { deepanvil: "bin/deepanvil.js" };
      manifest.dependencies = { "@deepanvil-agent/deepanvil": version };
      cpSync(path.join(root, "npm/deepanvil/bin"), path.join(dir, "bin"), { recursive: true });
    } else {
      manifest.name = "@deepanvil-agent/deepanvil";
      manifest.version = `${version}-${suffix}`;
      const vendor = path.join(dir, "vendor", triple, "bin");
      mkdirSync(vendor, { recursive: true });
      writeFileSync(path.join(vendor, "deepanvil"), `#!/bin/sh
if [ "$1" != --version ]; then exit 2; fi
printf '%s\\n' 'deepanvil ${version}'
`, { mode: 0o755 });
    }
    writeFileSync(path.join(dir, "package.json"), JSON.stringify(manifest));
    execFileSync("npm", ["pack", "--offline", "--ignore-scripts", "--pack-destination", tarballs], {
      cwd: dir, env, stdio: "pipe",
    });
  }
  const output = execFileSync(process.execPath, [path.join(root, "scripts/release/smoke-npm.mjs"),
    "--version", version, "--stage-dir", stage, "--tarballs-dir", tarballs], {
    env, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"],
  });
  assert.match(output, /deepanvil --version: deepanvil 1\.2\.3/);
  assert.match(output, /deepanvil --version: deepanvil 1\.2\.3/);
});
