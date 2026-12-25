## dacq v0.1.1

Installing, updating or removing the login service no longer cancels jobs without a word.

### What changed

- `dacq service install` and `dacq service uninstall` have to stop the daemon. That cancels jobs
  from `dacq submit`, jobs from other machines and jobs sent to them with `--offload`, also those
  that still wait. If there are any, both commands now list them, change nothing and exit 125.
  `--force` goes on anyway. Jobs that a plain `dacq run` runs or keeps in line go on as before.
- `dacq service install --help` shows the help.

### Updating from v0.1.0

Follow the [update steps](https://github.com/Danielw412/dacq/blob/v0.1.1/docs/INSTALL.md#update-or-roll-back)
and check `dacq status` yourself this time. The `dacq service uninstall` of v0.1.0 does not have the
check yet. A daemon of v0.1.0 cannot say which jobs would end either, so v0.1.1 lists every job that
it runs or keeps in line, but not those that it has sent to other machines.

### Get started

- [Windows and Linux quick start](https://github.com/Danielw412/dacq/tree/v0.1.1#install-it-yourself)
- [Instructions for an agent setting up dacq](https://github.com/Danielw412/dacq/blob/v0.1.1/skills/dacq/SKILL.md)
- [Manual installation and SHA-256 verification](https://github.com/Danielw412/dacq/blob/v0.1.1/docs/INSTALL.md)
- [Optional fleet setup and trust requirements](https://github.com/Danielw412/dacq/blob/v0.1.1/docs/FLEET.md)

Download **install.ps1** for Windows x64 or **install.sh** for x86-64 Linux with glibc.
The scripts verify the matching executable before installing it. Use `-Service` or
`--service` for startup at login. For a manual install, use the standalone executable and
**SHA256SUMS** below. No Rust toolchain is needed.

Agent rules and remote execution are opt-in. Check `dacq doctor` and preview
`dacq agents install --dry-run` before adding global instructions.
