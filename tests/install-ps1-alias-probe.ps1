$ErrorActionPreference = 'Stop'
$installer = Join-Path (Split-Path -Parent $PSScriptRoot) 'install.ps1'
$tokens = $null
$errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($installer, [ref]$tokens, [ref]$errors)
if ($errors.Count) { throw "$errors" }
$probe = $ast.Find({ param($node)
    $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq 'Get-DeepAnvilVersion'
}, $true)
if (-not $probe) { throw 'Get-DeepAnvilVersion is missing' }
. ([scriptblock]::Create($probe.Extent.Text))

$dir = Join-Path ([IO.Path]::GetTempPath()) ('deepanvil-alias-probe-' + [guid]::NewGuid())
New-Item -ItemType Directory -Path $dir | Out-Null
try {
    $exe = Join-Path $dir 'deepanvil.cmd'
    Set-Content $exe -Encoding Ascii -Value @('@echo off', 'echo deepanvil 0.5.34', 'echo legacy launcher warning 1>&2', 'exit /b 0')
    $version = Get-DeepAnvilVersion $exe
    if ($version -ne 'deepanvil 0.5.34') { throw "Unexpected version: $version" }
    Set-Content $exe -Encoding Ascii -Value @('@echo off', 'exit /b 1')
    $version = Get-DeepAnvilVersion $exe
    if ($null -ne $version) { throw "Failed probe returned: $version" }
    Write-Output 'Legacy DeepAnvil alias probe passed with ErrorActionPreference=Stop'
    exit 0
} finally {
    Remove-Item -LiteralPath $dir -Recurse -Force
}
