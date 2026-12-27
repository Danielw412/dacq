## dacq v0.3.0

Find out what your jobs wait for, and what would make the queue faster.

### What's new

- `dacq stats` sums up the last 24 hours of a machine: what jobs waited for, which locks held them up,
  which commands took the most time, and which used more memory than was set aside. `--since 72h` looks
  further back and `--json` is for scripts. The
  [guide](https://github.com/Danielw412/dacq/blob/v0.3.0/docs/USAGE.md#finding-out-what-is-slow) says
  what may help in each case.
- The history now records when each job got its slot and how long it waited for a lock, a slot, memory
  and so on. Setup on another machine no longer looks like waiting in line.
- A new performance log has the CPU, memory and temperature every 30 seconds while there are jobs. It
  also says why a job with `--offload` ran on your own machine after all. An idle daemon still does
  nothing.

Both files stay on the machine and are limited to about 1 MB each.

### Updating

Follow the [update steps](https://github.com/Danielw412/dacq/blob/v0.3.0/docs/INSTALL.md#update-or-roll-back).
In a fleet, update the hub first, then the other machines. Different versions work together. Each
machine starts to record once it is updated; earlier jobs show up as "not recorded" in `dacq stats`.

### Get started

- [Windows and Linux quick start](https://github.com/Danielw412/dacq/tree/v0.3.0#install-it-yourself)
- [Instructions for an agent setting up dacq](https://github.com/Danielw412/dacq/blob/v0.3.0/skills/dacq/SKILL.md)
- [Manual installation and SHA-256 verification](https://github.com/Danielw412/dacq/blob/v0.3.0/docs/INSTALL.md)
- [Optional fleet setup and trust requirements](https://github.com/Danielw412/dacq/blob/v0.3.0/docs/FLEET.md)

Download **install.ps1** for Windows x64 or **install.sh** for x86-64 Linux with glibc.
The scripts verify the matching executable before installing it. Use `-Service` or
`--service` for startup at login. For a manual install, use the standalone executable and
**SHA256SUMS** below. No Rust toolchain is needed.

Agent rules and remote execution are opt-in. Check `dacq doctor` and preview
`dacq agents install --dry-run` before adding global instructions.
