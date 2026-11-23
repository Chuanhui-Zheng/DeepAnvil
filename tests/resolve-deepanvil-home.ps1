$ErrorActionPreference = 'Stop'
$installer = Join-Path $PSScriptRoot '../install.ps1'
$tokens = $null
$errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($installer, [ref]$tokens, [ref]$errors)
if ($errors.Count) { throw ($errors | Out-String) }
$definition = $ast.Find({ param($node) $node -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq 'Resolve-DeepAnvilHome' }, $true)
. ([scriptblock]::Create($definition.Extent.Text))
$account = Join-Path ([IO.Path]::GetTempPath()) ("deepanvil-resolver-" + [guid]::NewGuid())
$oldDeepAnvil, $oldDeepAnvil = $env:DEEPANVIL_HOME, $env:DEEPANVIL_HOME
try {
    $env:DEEPANVIL_HOME = $null
    $env:DEEPANVIL_HOME = $null
    $deepanvil = Join-Path $account '.deepanvil'
    $deepanvil = Join-Path $account '.deepanvil'
    New-Item -ItemType Directory -Path $deepanvil, $deepanvil | Out-Null
    Set-Content -LiteralPath (Join-Path $deepanvil 'config.toml') -Value '# stray'
    if ((Resolve-DeepAnvilHome $account) -ne $deepanvil) { throw 'Stray directory replaced DeepAnvil home' }
    foreach ($name in @('.deepanvil-home', 'migrated-from-deepanvil.json')) {
        $marker = Join-Path $deepanvil $name
        New-Item -ItemType File -Path $marker | Out-Null
        if ((Resolve-DeepAnvilHome $account) -ne $deepanvil) { throw "Marker $name did not select DeepAnvil" }
        Remove-Item -LiteralPath $marker -Force
    }
    $external = Join-Path $account 'external-home'
    New-Item -ItemType Directory -Path $external | Out-Null
    $linkType = if ($env:OS -eq 'Windows_NT') { 'Junction' } else { 'SymbolicLink' }
    Remove-Item -LiteralPath $deepanvil -Force
    New-Item -ItemType $linkType -Path $deepanvil -Target $external | Out-Null
    if ((Resolve-DeepAnvilHome $account) -ne $deepanvil) { throw 'External DeepAnvil link was ignored' }
    Remove-Item -LiteralPath $deepanvil -Force
    New-Item -ItemType $linkType -Path $deepanvil -Target $deepanvil | Out-Null
    if ((Resolve-DeepAnvilHome $account) -ne $deepanvil) { throw 'Compatibility link replaced the unmarked DeepAnvil home' }
    Remove-Item -LiteralPath $deepanvil -Force
    New-Item -ItemType $linkType -Path $deepanvil -Target $external | Out-Null
    Remove-Item -LiteralPath $external
    if ((Resolve-DeepAnvilHome $account) -ne $deepanvil) { throw 'A broken DeepAnvil link selected DeepAnvil' }
    Write-Output 'PowerShell home resolution passed'
} finally {
    $env:DEEPANVIL_HOME, $env:DEEPANVIL_HOME = $oldDeepAnvil, $oldDeepAnvil
    Remove-Item -LiteralPath $account -Recurse -Force
}
