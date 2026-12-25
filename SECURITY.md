# Security

Report a vulnerability through [GitHub private vulnerability reporting](https://github.com/Danielw412/dacq/security/advisories/new).
Include the affected version, OS, a minimal reproduction and the impact. Use synthetic data.
Keep exploit details, credentials and private repository contents out of public issues.

## Trust boundaries

- Run dacq as a normal user. Local clients share that user's queue. A foreground command
  runs with its caller's permissions. Submitted and remote jobs run under the daemon account.
  Only enable these features where the users and agents can be trusted with that account.
- Job history, command arguments, logs, workspace caches and status output can contain
  sensitive information. Avoid secrets in commands. Redact diagnostics before sharing.
- The local queue needs no network listener. Fleet mode uses Tailscale and a shared token.
  Limit access to trusted peers with tailnet policy. Anyone with network access and the
  token can request arbitrary commands on a worker that accepts remote jobs.
- Only offload trusted projects. A snapshot can include uncommitted secrets, and deployment
  scripts, dependency setup and tests run on the worker. Review `.dacq.toml` and `--pull`.
- If a token leaks, isolate the affected peers, stop accepting jobs and replace the token
  across the fleet. Restart the hub and daemons. Investigate executed jobs and rotate any
  credentials those accounts could access.

Release installers verify the binary checksum. The published checksums share the GitHub
release's trust boundary. See [manual verification](docs/INSTALL.md#install-a-standalone-binary).
