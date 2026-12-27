# dacq

**One job queue for all your AI coding agents.** Run builds, tests and package installs on
Windows or Linux without every agent starting a heavy job at once.

[![CI](https://github.com/Danielw412/dacq/actions/workflows/ci.yml/badge.svg)](https://github.com/Danielw412/dacq/actions/workflows/ci.yml)
[![GitHub release](https://img.shields.io/github/v/release/Danielw412/dacq)](https://github.com/Danielw412/dacq/releases/latest)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

```sh
dacq run -- npm test
```

If another agent is building and memory is tight, you see your place in line and why you're
waiting. When there's room, the command runs in your terminal with its usual output and exit code.
The queue learns how much memory each command uses. Short jobs can move into a separate light queue.

**dacq** stands for Distributed Agent Compute Queue. One Rust binary runs the local queue.
No account, server setup or configuration file is required. If you have another trusted machine,
you can [offload jobs over Tailscale](docs/FLEET.md).

## Ask your agent to set it up

Copy this into Claude Code, Codex, Gemini CLI, Antigravity or OpenCode.

> Set up dacq for my user using https://github.com/Danielw412/dacq/blob/main/skills/dacq/SKILL.md.
> Install the latest GitHub release and start the local queue at login. Show me the agent
> instruction changes before applying them. Verify that jobs go through the queue. Keep it local.

## Install it yourself

Run one command as your normal user. These [GitHub Releases](https://github.com/Danielw412/dacq/releases/latest)
installers verify the binary's SHA-256, install it in your user directory, start the queue at
login and run `dacq doctor`. Agent instructions are a separate step.

**Windows x64** · PowerShell

```powershell
& ([scriptblock]::Create((New-Object Net.WebClient).DownloadString('https://github.com/Danielw412/dacq/releases/latest/download/install.ps1'))) -Service
```

**Linux x86-64** · glibc, curl and a systemd user session

```sh
installer=$(curl -fsSL https://github.com/Danielw412/dacq/releases/latest/download/install.sh) &&
  sh -c "$installer" -- --service &&
  export PATH="$HOME/.local/bin:$PATH"
```

These commands execute a downloaded script. To inspect it first, skip the service, or install
from a specific version, see [manual installation and updates](docs/INSTALL.md).
Restart open agents so they see `dacq` on PATH.

### Verify and connect your agents

```sh
dacq run -- dacq --version
dacq status
dacq agents install --dry-run
```

Look for the finished job in `dacq status`. If the preview looks right, run `dacq agents install`
and start a new agent session. This adds a managed section to each detected agent's global
instructions. Remove it with `dacq agents uninstall`. Agents decide when to follow the rule.
Only commands launched through dacq are queued.

## Everyday use

| What you need | Command |
|---|---|
| Run a build when there's room | `dacq run -- cargo build` |
| Keep tests sharing a database apart | `dacq run --lock test-db -- npm test` |
| Stop a hung job after 20 minutes | `dacq run --time-limit 20m -- pytest` |
| Leave work running and get an ID | `dacq submit -- npm test` |
| Read output or wait for the exit code | `dacq logs ID` or `dacq wait ID` |
| Say what a run is for | `dacq run --purpose "Check that cart totals include tax" -- npm test` |
| Watch your machines in a browser | `dacq dashboard` |
| See what jobs waited for and where time went | `dacq stats` |
| Check the queue from a script | `dacq status --json` |
| Stop your job and its subprocesses | `dacq cancel ID` |
| Try another trusted machine when busy | `dacq run --offload -- npm test` |

Use dacq for commands that finish. Keep quick Git commands, dev servers and watch mode outside
the queue. If the daemon is unavailable, `dacq run` warns and runs locally without waiting.
A successful command alone doesn't prove the queue is active.

## Documentation

- [Install, update, troubleshoot or uninstall](docs/INSTALL.md)
- [Agent setup and operating instructions](skills/dacq/SKILL.md)
- [Queue settings, examples and exit codes](docs/USAGE.md)
- [Set up a Tailscale fleet](docs/FLEET.md)
- [Watch it in the dashboard and label runs](docs/DASHBOARD.md)
- [Design](docs/DESIGN.md) · [Contributing and releases](CONTRIBUTING.md) · [Security](SECURITY.md) · [MIT license](LICENSE)
