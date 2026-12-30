## dacq v0.3.1

Elapsed times in the dashboard count up every second.

### What changed

- In `dacq dashboard`, elapsed times only moved with the refresh every five seconds. They now run on
  in between. They stop while updates are paused or the connection is lost, so an old snapshot does
  not look live.

Nothing else changed since v0.3.0.

### Updating

Follow the [update steps](https://github.com/Danielw412/dacq/blob/v0.3.1/docs/INSTALL.md#update-or-roll-back).
Only the machine that runs `dacq dashboard` needs this version. The hub and the other machines can
stay on v0.3.0.

### Get started

- [Windows and Linux quick start](https://github.com/Danielw412/dacq/tree/v0.3.1#install-it-yourself)
- [Instructions for an agent setting up dacq](https://github.com/Danielw412/dacq/blob/v0.3.1/skills/dacq/SKILL.md)
- [Manual installation and SHA-256 verification](https://github.com/Danielw412/dacq/blob/v0.3.1/docs/INSTALL.md)
- [Optional fleet setup and trust requirements](https://github.com/Danielw412/dacq/blob/v0.3.1/docs/FLEET.md)

Download **install.ps1** for Windows x64 or **install.sh** for x86-64 Linux with glibc.
The scripts verify the matching executable before installing it. Use `-Service` or
`--service` for startup at login. For a manual install, use the standalone executable and
**SHA256SUMS** below. No Rust toolchain is needed.

Agent rules and remote execution are opt-in. Check `dacq doctor` and preview
`dacq agents install --dry-run` before adding global instructions.
