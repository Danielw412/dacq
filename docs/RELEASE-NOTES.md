## dacq v0.1.0

The first public release of Distributed Agent Compute Queue lets several coding agents
share one Windows or Linux machine. Queue builds and tests, see why a command is waiting,
or send portable jobs to a trusted machine over Tailscale.

### Get started

- [Windows and Linux quick start](https://github.com/Danielw412/dacq/tree/v0.1.0#install-it-yourself)
- [Instructions for an agent setting up dacq](https://github.com/Danielw412/dacq/blob/v0.1.0/skills/dacq/SKILL.md)
- [Manual installation and SHA-256 verification](https://github.com/Danielw412/dacq/blob/v0.1.0/docs/INSTALL.md)
- [Optional fleet setup and trust requirements](https://github.com/Danielw412/dacq/blob/v0.1.0/docs/FLEET.md)

Download **install.ps1** for Windows x64 or **install.sh** for x86-64 Linux with glibc.
The scripts verify the matching executable before installing it. Use `-Service` or
`--service` for startup at login. For a manual install, use the standalone executable and
**SHA256SUMS** below. No Rust toolchain is needed.

Agent rules and remote execution are opt-in. Check `dacq doctor` and preview
`dacq agents install --dry-run` before adding global instructions.
