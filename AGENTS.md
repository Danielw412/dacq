# Working on dacq

Read `docs/DESIGN.md` first. It is the contract between modules.

## Rules

- **Dependencies** are the ones in `Cargo.toml`. Ask before adding another, or a feature that pulls in
  more than a little code. Every dependency is compiled on small laptops.
- **Every module has one owner at a time.** Need something from another module? Use its API and a fake.
  To change `proto`, `wire`, `config` or another module's public API, tell the lead first; additive
  changes are fine if you mention them in the PR.
- **One thread.** The runtime is Tokio's `current_thread`. Never block it: file work that can be slow
  goes to `spawn_blocking`. Never hold a std lock across an await.
- **`unsafe` is for system calls**, in `proc`, `metrics`, `ipc` and `setup` only, each block with a
  `// SAFETY:` comment that says why it is sound. Wrap handles and file descriptors in owned types.
- No `unwrap`, `expect` or indexing on anything that comes from outside the process.
- **Test with `DACQ_HOME` set to a temp dir** (or `Paths::under`). Never touch the real config, install a
  real service or edit real agent instruction files (`~/.claude`, `~/.codex`, `~/.gemini`), from a test
  or by hand.
- **Clean up.** Tests leave no processes, sockets or temp files. Stop only what you started, by PID.
- Bug fixes come with a test that failed before.
- Comments explain why. Messages to users are short, plain and say what to do next.

## Checks

These machines are shared and small. `.cargo/config.toml` limits build jobs; on linuxbox also export
`CARGO_BUILD_JOBS=2`. Run one Cargo command at a time.

```
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --target x86_64-pc-windows-msvc -- -D warnings     # from Linux
cargo clippy --all-targets --target x86_64-unknown-linux-gnu -- -D warnings   # from Windows
cargo test
```

The cross-target check needs no linker, so run it before you push. While you work, run the tests you are
editing (`cargo test sched::`), and everything once before a PR. Do not build in release mode unless you
are measuring.

Cargo is on PATH on Windows. On lapless and linuxbox run `. ~/.cargo/env` first.

Disk is tight, above all on Windows. Use your worktree's own `target`, never a second target directory,
and run `cargo clean` when your PR is merged or you stop for good.

## Pull requests

One branch and one PR per workstream, against `main`, conventional commit titles. The lead reviews and
merges. CI must be green on Linux and Windows.
