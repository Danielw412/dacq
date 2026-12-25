# Contributing

Use [GitHub Issues](https://github.com/Danielw412/dacq/issues) for bugs and feature requests.
For a bug, include `dacq --version`, OS, a minimal command, expected and actual behavior and
redacted `dacq doctor` output. Report vulnerabilities [privately](SECURITY.md).

Read [the design](docs/DESIGN.md) and [project conventions](AGENTS.md). Use Rust 1.100+ and
Git. Keep dependencies small and include a failing regression test for a bug fix. Isolate
tests with a temporary `DACQ_HOME` or `Paths::under`. Never change live services or real agent
instructions during a test.

Run the following checks one at a time. On a shared machine with dacq installed, prefix
heavy commands with `dacq run --`.

```sh
cargo fmt --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

Also check the other platform with Clippy as described in [AGENTS.md](AGENTS.md). Open
a focused PR against `main`. Both native CI jobs must pass, including the installer tests.

## Publishing a GitHub release

1. Update the package version, lockfile and [release notes](docs/RELEASE-NOTES.md). Merge
   the reviewed changes after CI passes. Use a clean checkout of that commit on `main`.
2. Create and push the matching tag, for example `git tag -a v0.1.0 -m "dacq v0.1.0"`
   and `git push origin v0.1.0`. Use a new tag for each release.
3. [CI](.github/workflows/ci.yml) tests both platforms, builds optimized native binaries,
   generates installers with the tag and SHA-256 embedded, and tests them in temporary homes.
   Only a matching tag on a commit reachable from `main` can create the draft release.
4. Review the draft, version and notes. Download all five assets to an empty directory
   and verify `sha256sum -c SHA256SUMS`. Check both installers reference the correct
   version and binary hashes. Publish as the latest release, then check the public
   `releases/latest/download/` links from the README.
