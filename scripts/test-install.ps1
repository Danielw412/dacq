# Exercise the published script without using the network, login task or user PATH.
$ErrorActionPreference = 'Stop'
$root = Join-Path ([IO.Path]::GetTempPath()) ("dacq install " + [guid]::NewGuid())
$env:DACQ_HOME = Join-Path $root 'home'
$bin = Join-Path $root 'bin'
$exe = Join-Path $bin 'dacq.exe'
$asset = 'dist/dacq-windows-x86_64.exe'
$script = [scriptblock]::Create([IO.File]::ReadAllText((Resolve-Path 'dist/install.ps1')))
$version = (& ".\$asset" --version).Split(' ')[1]
$corrupt = $false

function Invoke-WebRequest {
    param([switch]$UseBasicParsing, $Uri, $OutFile)
    if ($Uri -ne "https://github.com/Danielw412/dacq/releases/download/v$version/dacq-windows-x86_64.exe") {
        throw "Wrong download URL $Uri"
    }
    if ($corrupt) { Set-Content -LiteralPath $OutFile 'bad download' }
    else { Copy-Item -LiteralPath $asset -Destination $OutFile }
}

try {
    $codex = Join-Path $env:DACQ_HOME '.codex'
    [void][IO.Directory]::CreateDirectory($codex)
    & $script -BinDir $bin
    if (Test-Path (Join-Path $codex 'AGENTS.md')) { throw 'Changed instructions by default' }
    Set-Content -LiteralPath $exe 'old version'
    $corrupt = $true
    try {
        & $script -BinDir $bin
        throw 'Accepted a corrupt download'
    } catch {
        if ($_ -notmatch 'SHA-256 verification failed') { throw }
    }
    if ((Get-Content -LiteralPath $exe) -ne 'old version') { throw 'Overwrote good installation' }
    $corrupt = $false
    & $script -BinDir $bin -Agents
    & $script -BinDir $bin -Agents
    if (!((& $exe agents status) -match 'Codex .*has the rule')) { throw 'Missing agent rule' }
    if (@(Get-ChildItem -LiteralPath $bin -Force).Count -ne 1) { throw 'Left temporary files' }
} finally {
    if (Test-Path -LiteralPath $root) { Remove-Item -LiteralPath $root -Recurse -Force }
}
