# Install dacq

For the shortest path, use the [quick start](../README.md#install-it-yourself). All downloads
come from [GitHub Releases](https://github.com/Danielw412/dacq/releases/latest). Use the
**release assets**, since the source templates in `scripts/` have no version or digest yet.

| Host | Installer | Standalone executable | Login service |
|---|---|---|---|
| Windows x64 | [install.ps1](https://github.com/Danielw412/dacq/releases/latest/download/install.ps1) | [dacq-windows-x86_64.exe](https://github.com/Danielw412/dacq/releases/latest/download/dacq-windows-x86_64.exe) | Task Scheduler |
| Linux x86-64, glibc | [install.sh](https://github.com/Danielw412/dacq/releases/latest/download/install.sh) | [dacq-linux-x86_64](https://github.com/Danielw412/dacq/releases/latest/download/dacq-linux-x86_64) | systemd user unit |

Linux builds use Ubuntu 22.04. For an older glibc, try building from source. macOS and ARM
release binaries are unavailable. Install inside the OS running the commands. WSL and Windows
have independent queues.

## Review the installer

Download the script above, inspect it, then run it from the download directory as your
normal user. Each script fetches the matching versioned executable, verifies its embedded
SHA-256 and runs `--version` before replacing anything. These checks detect corrupt or mixed
downloads. Trust in the installer itself depends on GitHub and the repository maintainers.

| Action | PowerShell | Linux |
|---|---|---|
| Install the binary | `.\install.ps1` | `sh install.sh` |
| Also start now and at login, then check health | `.\install.ps1 -Service` | `sh install.sh --service` |
| Also add the global rule to every detected agent | `.\install.ps1 -Service -Agents` | `sh install.sh --service --agents` |
| Choose a directory and manage PATH yourself | `.\install.ps1 -BinDir C:\Tools` | `sh install.sh --bin-dir "$HOME/bin"` |

- Windows installs in `$HOME\.local\bin` and adds it to your user PATH by default.
  Reopen existing terminals and apps. If script execution is restricted, use the standalone
  binary below. Leave your execution policy in place.
- Linux installs in `~/.local/bin`. If needed, add `export PATH="$HOME/.local/bin:$PATH"` once
  to your shell's startup file and open a new terminal. The installer leaves shell files alone.
- The service option restarts an existing service. If that would cancel jobs, versions after
  v0.1.0 list them and leave the service as it is. The new binary is installed by then, so
  run `dacq service install` again when they are done.
  If service setup or the health check fails, the binary stays installed. Resolve the reported
  issue before adding agent instructions.

## Install a standalone binary

Download the executable and [SHA256SUMS](https://github.com/Danielw412/dacq/releases/latest/download/SHA256SUMS)
from the same release into an empty directory. Compare the full hash before running it.

**PowerShell**

```powershell
$hash = (Get-FileHash .\dacq-windows-x86_64.exe -Algorithm SHA256).Hash
if ("$hash  dacq-windows-x86_64.exe" -notin (Get-Content .\SHA256SUMS)) { throw 'Checksum mismatch' }
```

Rename it to `dacq.exe` and put it in a directory on PATH. Keep it there while using the service.

**Linux**

```sh
grep '  dacq-linux-x86_64$' SHA256SUMS | sha256sum -c - &&
  install -Dm755 dacq-linux-x86_64 "$HOME/.local/bin/dacq"
```

**From source** with Git, Rust 1.100+ and the native linker, from a checked-out release tag,
run `cargo install --locked --path .`. Cargo usually puts the executable in `~/.cargo/bin`.

## Start and verify

Run `dacq service install` once if you installed only the binary. Alternatively, leave
`dacq daemon` running in a dedicated terminal. This works without systemd or permission to
create a scheduled task. The queue stops when that terminal closes.

```sh
dacq --version
dacq service status
dacq doctor
dacq run -- dacq --version
dacq status
```

The doctor checks the daemon version, configuration, login service, metrics and any configured
fleet. It exits 1 when it finds a problem, including a missing login service for a foreground
daemon. Look for a finished job in the last command. Run this check outside another dacq job.

### Agent integration

`dacq agents install --dry-run` previews a marked Markdown block in the following paths under
the user's home. Only existing **directories** qualify. Each file can be created if absent.

| Agent | Global instructions |
|---|---|
| Claude Code | `.claude/CLAUDE.md` |
| Codex | `.codex/AGENTS.md` |
| Gemini CLI and Antigravity | `.gemini/GEMINI.md` |
| OpenCode | `.config/opencode/AGENTS.md` |

`dacq agents install` applies the changes to all detected agents. `dacq agents status`
reports which have the current rule. Repeating the install refreshes that block. Keep your
own rules outside the markers. For one project only, put a rule like “Run builds and test
suites with `dacq run --`” in that project's instructions instead.

## Update or roll back

1. Check `dacq status`. Wait for submitted jobs, jobs from other machines and jobs sent to
   them with `--offload`: a service restart cancels these. Versions after v0.1.0 refuse to
   stop the service until then, unless you add `--force`. Check `dacq service status` for a
   hub too.
2. Stop a manually started daemon, or run `dacq service uninstall`. On a hub host also
   run `dacq service uninstall hub`. Windows may lock the running executable.
3. Repeat the installer from the desired [release](https://github.com/Danielw412/dacq/releases).
   For pinned URLs, replace `latest/download` with `download/v0.1.0`, substituting the tag.
   Use the same directory and install method as before.
4. Restore only the services you used, hub first, then the daemon. Check `dacq doctor`
   and `dacq agents status`. Preview and refresh any outdated rules.

## Troubleshooting

- **Command missing or the wrong version runs** — Check `Get-Command dacq -All` or
  `type -a dacq`. Run the installed file by absolute path and correct PATH order.
- **No daemon or service won't start** — Run `dacq daemon` in a terminal to see errors.
  Fix invalid settings, close the foreground daemon and retry `dacq service install`.
  On Linux, check `journalctl --user -u dacq.service`. The unit captures PATH at install time.
- **Agent reports “not found”** — Start the agent once, check the directories above and
  rerun the preview. Custom configuration directories may require a manual rule.
- **Installer says checksum mismatch** — Stop. Fetch a fresh copy from the same tagged
  release. Report persistent mismatches without running the file.
- **A job is waiting** — `dacq status` shows the reason. See [queue behavior](USAGE.md).

## Uninstall

Wait for an idle queue. Run `dacq agents uninstall --dry-run`, then `dacq agents uninstall`
if you enabled it. Run `dacq service uninstall` and, on a hub host, `dacq service uninstall hub`.
Stop any foreground daemon. Remove the executable, or use `cargo uninstall dacq` for Cargo.
Keep shared PATH entries used by other tools. [Config and state](USAGE.md#files) stay on disk,
including any fleet token and cached workspaces. Review those directories before deleting them.
