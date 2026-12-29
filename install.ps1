# DeepAnvil Agent installer for Windows PowerShell.
# Usage: irm https://chuanhui-zheng.github.io/DeepAnvil/install.ps1 | iex
# Env:   DEEPANVIL_REPO (git URL), DEEPANVIL_REF (branch/tag), DEEPANVIL_INSTALL_ROOT (prefix)
$ErrorActionPreference = "Stop"

$Repo = if ($env:DEEPANVIL_REPO) { $env:DEEPANVIL_REPO } else { "https://github.com/Chuanhui-Zheng/DeepAnvil.git" }
$Ref = if ($env:DEEPANVIL_REF) { $env:DEEPANVIL_REF } else { "main" }
$Root = if ($env:DEEPANVIL_INSTALL_ROOT) { $env:DEEPANVIL_INSTALL_ROOT } else { Join-Path $HOME ".local" }

function Fail($message) {
  Write-Error "deepanvil-install: $message"
  exit 1
}

if (-not (Get-Command cargo -ErrorAction SilentlyContinue)) {
  Fail "Rust/Cargo is required. Install it from https://rustup.rs and re-run."
}
if (-not (Get-Command git -ErrorAction SilentlyContinue)) {
  Fail "git is required to fetch the sources."
}

$Temp = Join-Path ([System.IO.Path]::GetTempPath()) ("deepanvil-install-" + [guid]::NewGuid().ToString("N"))
try {
  Write-Host "deepanvil-install: fetching $Repo ($Ref)"
  & git clone --depth 1 --branch $Ref $Repo (Join-Path $Temp "DeepAnvil")
  if ($LASTEXITCODE -ne 0) { Fail "could not clone $Repo at $Ref" }

  Write-Host "deepanvil-install: building deepanvil (this takes a few minutes the first time)"
  Push-Location (Join-Path $Temp "DeepAnvil")
  try {
    & cargo install --path . --locked --root $Root
    if ($LASTEXITCODE -ne 0) { Fail "cargo install failed" }
  } finally {
    Pop-Location
  }
  $Bin = Join-Path $Root "bin"
  Write-Host "deepanvil-install: installed to $(Join-Path $Bin 'deepanvil.exe')"
  $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
  if (($UserPath -split ';') -notcontains $Bin) {
    Write-Host "deepanvil-install: add $Bin to your PATH to run 'deepanvil'"
  }
} finally {
  if (Test-Path $Temp) { Remove-Item -Recurse -Force $Temp }
}
