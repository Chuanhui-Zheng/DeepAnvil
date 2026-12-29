#!/usr/bin/env node
import { spawnSync } from "node:child_process";
import { copyFileSync, mkdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const result = spawnSync("cargo", ["build", "--release", "--locked", "--bin", "deepanvil"], {
  cwd: root,
  stdio: "inherit"
});
if (result.status !== 0) {
  console.error("deepanvil npm install: cargo build failed");
  process.exit(result.status ?? 1);
}
const binary = process.platform === "win32" ? "deepanvil.exe" : "deepanvil";
const outDir = path.join(root, ".npm-bin");
mkdirSync(outDir, { recursive: true });
copyFileSync(path.join(root, "target", "release", binary), path.join(outDir, binary));
