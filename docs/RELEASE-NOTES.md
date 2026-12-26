## dacq v0.2.0

See what all your machines are doing in one page, and what each job is for.

### What's new

- `dacq dashboard` opens a read-only page with every machine's CPU, free memory, temperature and
  slots, and the jobs that run or wait with the reason why. Without a fleet it shows this machine.
  It listens only on 127.0.0.1 and asks for nothing while nobody looks. Try it with `--demo`. The
  [guide](https://github.com/Danielw412/dacq/blob/v0.2.0/docs/DASHBOARD.md) also covers opening it
  on your phone through Tailscale.
- `dacq run` and `dacq submit` take `--purpose "Check that cart totals include tax"`. The dashboard
  and `dacq status` show it.
- Jobs show the name of their repository, also from a subdirectory or a linked Git worktree.
  `--project NAME` changes it.
- The rule for coding agents asks them for a purpose in the same command.

Everybody who can open the dashboard sees machine names, projects, purposes and program names.
It leaves out arguments, paths, environment variables and output. Do not put secrets in a purpose.

### Updating

Follow the [update steps](https://github.com/Danielw412/dacq/blob/v0.2.0/docs/INSTALL.md#update-or-roll-back).
In a fleet, update the hub first, then the other machines. Different versions work together, but an
older hub or daemon drops purposes and project names. Then run `dacq agents install --dry-run` and
`dacq agents install` to refresh the rule for your agents.

### Get started

- [Windows and Linux quick start](https://github.com/Danielw412/dacq/tree/v0.2.0#install-it-yourself)
- [Instructions for an agent setting up dacq](https://github.com/Danielw412/dacq/blob/v0.2.0/skills/dacq/SKILL.md)
- [Manual installation and SHA-256 verification](https://github.com/Danielw412/dacq/blob/v0.2.0/docs/INSTALL.md)
- [Optional fleet setup and trust requirements](https://github.com/Danielw412/dacq/blob/v0.2.0/docs/FLEET.md)

Download **install.ps1** for Windows x64 or **install.sh** for x86-64 Linux with glibc.
The scripts verify the matching executable before installing it. Use `-Service` or
`--service` for startup at login. For a manual install, use the standalone executable and
**SHA256SUMS** below. No Rust toolchain is needed.

Agent rules and remote execution are opt-in. Check `dacq doctor` and preview
`dacq agents install --dry-run` before adding global instructions.
