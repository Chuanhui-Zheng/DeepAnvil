#!/usr/bin/env node
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const binary = path.join(
  root,
  ".npm-bin",
  process.platform === "win32" ? "deepanvil.exe" : "deepanvil"
);
const child = spawn(binary, process.argv.slice(2), {
  stdio: "inherit",
  env: { ...process.env, DEEPANVIL_MANAGED_BY_NPM: "1" }
});
child.on("error", (error) => {
  console.error(error);
  process.exit(1);
});
child.on("exit", (code, signal) => {
  if (signal) process.kill(process.pid, signal);
  else process.exit(code ?? 1);
});
