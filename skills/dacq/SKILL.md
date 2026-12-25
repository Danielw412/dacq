---
name: dacq
description: Install, verify, update and use dacq, the shared build and test queue for AI coding agents on Windows and Linux. Use when asked to set up dacq, queue heavy commands, investigate waiting jobs or configure agent integration.
compatibility: Windows x64 with PowerShell or Linux x86-64 with glibc. Installation uses GitHub Releases.
---

# Set up dacq for the current user

Use these steps when asked to install or update dacq. For a normal coding task with dacq
already installed, skip to **Run jobs**. Never install software just because the command is missing.

1. Check the host OS and architecture and look for existing copies with `Get-Command dacq -All`
   or `command -v dacq`. If found, check `dacq --version`, `dacq service status`, `dacq status`
   and `dacq agents status`. Preserve a working installation. For an upgrade, follow the
   [update instructions](https://github.com/Danielw412/dacq/blob/main/docs/INSTALL.md#update-or-roll-back).
   Leave existing fleet settings, custom paths and credentials alone.
2. Install for the requesting user on the host where agents run. Avoid sudo, elevated shells,
   temporary sandboxes and container-only paths. If `DACQ_HOME` is set, determine why before
   changing anything. The login service must use the user's regular environment.
3. For a requested login service, use the appropriate command below. To install only the
   binary, omit `-Service` or `--service`. If your tool needs approval for downloads, PATH,
   login tasks or instruction files, describe the exact changes and request that approval.
   For a pinned release replace `latest/download` with `download/vX.Y.Z`.

**Windows x64, PowerShell**

```powershell
& ([scriptblock]::Create((New-Object Net.WebClient).DownloadString('https://github.com/Danielw412/dacq/releases/latest/download/install.ps1'))) -Service
```

**Linux x86-64, glibc and systemd**

```sh
installer=$(curl -fsSL https://github.com/Danielw412/dacq/releases/latest/download/install.sh) &&
  sh -c "$installer" -- --service &&
  export PATH="$HOME/.local/bin:$PATH"
```

The installer checks the release binary against its embedded SHA-256. Stop on download or
verification errors. Use `$HOME/.local/bin/dacq` (Windows adds `.exe`) in a tool with stale PATH.
On Linux, if needed, offer to add the export once to the user's shell profile.
Without a login manager, explain how to run `dacq daemon` in a dedicated terminal.

## Verify setup

- Run `dacq doctor` and `dacq status`. Report any problem and its suggested fix. A missing
  login service is expected for a manually started daemon. If the queue is paused, respect it.
- Outside any existing dacq job, run `dacq run -- dacq --version`, then `dacq status`.
  Confirm the job appears. A nested invocation skips queuing. A daemon warning means the
  command may have run unqueued.
- Preview `dacq agents install --dry-run`. This affects **all detected global instruction files**.
  Apply with `dacq agents install` only within the user's authorization. Never hand-edit the
  managed block. Verify with `dacq agents status`. If none were detected, have the user start
  the agent once, then repeat detection. Never claim an absent integration is installed.
- Report the version, executable path, queue health, changed instruction paths and any need
  to restart terminals or agent sessions. Keep remote execution off unless requested separately.

## Run jobs

- Queue builds, test suites, project-wide linting, type checks, package installs and benchmarks
  with `dacq run -- COMMAND`. Run quick checks and persistent servers directly.
- Use a background tool for long waits. Let queued work wait. If tools time out, use
  `dacq run --max-wait 60s -- COMMAND`. On a dacq queue timeout (75), repeat the identical
  command in the same directory and session to reclaim its place.
- For long local commands, `dacq submit -- COMMAND` prints an ID. Use `dacq logs ID` and
  `dacq wait ID`. Cancel only jobs you own.
- Use `--offload` only with a trusted, configured fleet and a portable job. The worker gets
  uncommitted and untracked non-ignored files. Keep secrets, local dependencies and commands
  with side effects local. Exit 76 means the result is uncertain. Check for effects before retrying.
- See [usage](https://github.com/Danielw412/dacq/blob/main/docs/USAGE.md) and
  [fleet setup](https://github.com/Danielw412/dacq/blob/main/docs/FLEET.md).
