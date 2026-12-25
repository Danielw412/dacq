# GitHub Releases ships this script with the version and binary digest filled in.
[CmdletBinding()]
param(
    [switch]$Service,
    [switch]$Agents,
    [string]$BinDir = (Join-Path $HOME '.local\bin')
)
$ErrorActionPreference = 'Stop'
$tag = '@TAG@'
$digest = '@SHA256@'
$url = "https://github.com/Danielw412/dacq/releases/download/$tag/dacq-windows-x86_64.exe"

if ($env:OS -ne 'Windows_NT' -or
    ($env:PROCESSOR_ARCHITECTURE -ne 'AMD64' -and $env:PROCESSOR_ARCHITEW6432 -ne 'AMD64')) {
    throw 'This download requires x64 Windows. See docs/INSTALL.md for source builds.'
}
if ($Service -and $env:DACQ_HOME) {
    throw 'Unset DACQ_HOME before installing the login task.'
}

$dir = [IO.Directory]::CreateDirectory($ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($BinDir)).FullName
$exe = Join-Path $dir 'dacq.exe'
$temp = Join-Path $dir ("dacq-" + [guid]::NewGuid() + ".exe")
try {
    Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $temp
    if ((Get-FileHash -LiteralPath $temp -Algorithm SHA256).Hash -ne $digest) {
        throw 'SHA-256 verification failed. The existing installation is unchanged.'
    }
    if ((& $temp --version) -ne "dacq $($tag.Substring(1))" -or $LASTEXITCODE -ne 0) {
        throw 'Cannot run this release. Check your Windows version.'
    }
    if (![IO.File]::Exists($exe)) {
        [IO.File]::Move($temp, $exe)
    } elseif ((Get-FileHash -LiteralPath $exe -Algorithm SHA256).Hash -ne $digest) {
        try {
            # Windows PowerShell converts $null to an empty backup path.
            [IO.File]::Replace($temp, $exe, [NullString]::Value)
        } catch {
            throw "Cannot replace $exe. When the queue is idle, run 'dacq service uninstall', then retry. $_"
        }
    }
} finally {
    [IO.File]::Delete($temp)
}
Write-Output "Installed dacq $tag in $dir"

# A custom bin directory is for portable installs. Leave the user's PATH alone.
if (!$PSBoundParameters.ContainsKey('BinDir')) {
    $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
    if ($dir -notin ($userPath -split ';')) {
        [Environment]::SetEnvironmentVariable('Path', ("$dir;$userPath").TrimEnd(';'), 'User')
    }
    if ($dir -notin ($env:Path -split ';')) { $env:Path = "$dir;$env:Path" }
    Write-Output 'Restart open terminals and coding agents to pick up PATH.'
}
if ($Service) {
    & $exe service install
    if ($LASTEXITCODE) { throw "Cannot install the login task, see above. If that does not say why, run '$exe daemon' in a terminal." }
    & $exe doctor
    if ($LASTEXITCODE) { throw 'Follow the fixes from dacq doctor above.' }
} else {
    Write-Output "To start the queue now and at login, run: & '$exe' service install"
}
if ($Agents) {
    & $exe agents install
    if ($LASTEXITCODE) { throw 'Check the agent instruction paths listed above.' }
}
