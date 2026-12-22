#!/bin/sh
# DeepAnvil Agent installer: clone the latest sources and build the single binary.
# Usage: curl -fsSL https://chuanhui-zheng.github.io/DeepAnvil/install.sh | sh
# Env:   DEEPANVIL_REPO (git URL), DEEPANVIL_REF (branch/tag), DEEPANVIL_INSTALL_ROOT (prefix)
set -eu

REPO="${DEEPANVIL_REPO:-https://github.com/Chuanhui-Zheng/DeepAnvil.git}"
REF="${DEEPANVIL_REF:-main}"
ROOT="${DEEPANVIL_INSTALL_ROOT:-$HOME/.local}"

say() { printf '%s\n' "deepanvil-install: $*"; }
fail() { printf '%s\n' "deepanvil-install: error: $*" >&2; exit 1; }

if ! command -v cargo >/dev/null 2>&1; then
  fail "Rust/Cargo is required. Install it from https://rustup.rs and re-run."
fi
if ! command -v git >/dev/null 2>&1; then
  fail "git is required to fetch the sources."
fi

tmp="$(mktemp -d "${TMPDIR:-/tmp}/deepanvil-install.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT INT TERM

say "fetching $REPO ($REF)"
git clone --depth 1 --branch "$REF" "$REPO" "$tmp/DeepAnvil" >/dev/null 2>&1 \
  || fail "could not clone $REPO at $REF"

say "building deepanvil (this takes a few minutes the first time)"
(cd "$tmp/DeepAnvil" && cargo install --path . --locked --root "$ROOT")
say "installed to $ROOT/bin/deepanvil"
case ":$PATH:" in
  *":$ROOT/bin:"*) ;;
  *) say "add $ROOT/bin to your PATH to run 'deepanvil'" ;;
esac
