# Offload work to a trusted machine

A local queue works without a network. Add a fleet when another machine can run portable
tests or builds while yours is busy. The hub chooses a machine. Code and results travel
directly between the two machines.

**Only join machines and users you trust with your account and source code.** Anyone who
can reach a worker and authenticate with the shared fleet token can run commands as the
worker's user. Remote jobs are unsandboxed. Review [security considerations](../SECURITY.md)
before enabling a worker.

## Connect two machines

Use an always-on Linux machine as the hub and worker, and a Windows or Linux machine as
the client. [Install dacq](INSTALL.md) on both. Use the same release, connect both to
[Tailscale](https://tailscale.com/kb/1017/install), and install Git and the tools your job
needs. Restrict tailnet access to trusted peers on TCP 7711 (hub) and TCP 7710 (worker).
Keep these ports off the public internet.

1. On the Linux host, run `tailscale ip -4`. Substitute its address for `100.64.0.10` below.
   Create [config.toml](USAGE.md#files) or merge the following settings into existing sections.
   Use the Tailscale address even on the hub itself.

   ```toml
   [node]
   name = "builder"

   [fleet]
   hub = "100.64.0.10:7711"
   accept_remote = true
   ```

2. On the client, set a unique name and the same hub. Leave remote jobs disabled here.

   ```toml
   [node]
   name = "laptop"

   [fleet]
   hub = "100.64.0.10:7711"
   ```

3. Run `dacq token create` once on the hub. With SSH access from the hub to the client,
   send the token directly to the client's stdin. Replace `CLIENT` with the SSH destination
   and use the token path printed by the command if yours differs.

   ```sh
   ssh CLIENT dacq token import < "$HOME/.config/dacq/fleet.token"
   ```

   If SSH runs in the other direction, run this on the client with the Linux host as `BUILDER`.

   ```sh
   ssh BUILDER 'cat ~/.config/dacq/fleet.token' | dacq token import
   ```

   Check `dacq token status` on each machine. The fingerprints must match. Never paste a
   token into an agent chat, argument, issue or repository. Import replaces an existing token.

4. With both queues idle, run `dacq service install hub` on Linux, then `dacq service install`
   on **both** machines. Alternatively run `dacq hub` and each `dacq daemon` in dedicated
   terminals. Allow time for the nodes to connect. Run `dacq doctor` and `dacq status` on
   the client. Look for both names online.

5. From outside a repository on the client, try a job specifically on the worker.

   ```sh
   dacq run --offload --where node=builder -- git --version
   ```

   Expect `dacq: running on builder` and Git's version. Inside a repository this command would
   also send the working tree and could trigger dependency setup.

## Choose work to send

```sh
dacq run --offload -- npm test
dacq run --offload --where os=linux,tool=node -- npm test
dacq run --offload --pull "dist/**" -- npm run build
```

- Without a constraint the hub prefers local capacity. `--where` applies locally too.
  A missing hub or a failure before startup can cause a local fallback if the constraints
  allow it. Exit 76 means the result or transferred files are uncertain.
- The snapshot includes tracked changes and new, non-ignored files. Check `git status`
  first. Submodules, Git LFS, nested repositories and SHA-256 repositories are unsupported.
- Workers reuse checkouts. They install dependencies from supported lockfiles. The worker
  runs with its own environment plus allowed variables. Both ends filter `fleet.env_pass`,
  which defaults to `CI`, `NODE_ENV`, `FORCE_COLOR` and `NO_COLOR`.
- Outputs stay on the worker unless requested with `--pull`. Patterns are relative to the
  job directory and can be repeated. Matching new or changed files can overwrite local files.
  Keep package installs for your own checkout, deployments and jobs needing local services local.

Optional `.dacq.toml` at the repository root controls remote workspace preparation.

```toml
setup = "npm ci --legacy-peer-deps"
setup_key = ["package-lock.json"]
include = ["fixtures/ignored-sample.json"]
```

Use `setup = ""` to skip automatic setup. Review included ignored files for secrets.
Once offloading works, you can add `offload = true` under `[agents]` in the client's
`config.toml`, preview `dacq agents install --dry-run` and refresh the rule with
`dacq agents install`.

To leave, remove `fleet.hub`, disable `accept_remote` and refresh the local service when idle.
Remove the offload rule setting and refresh agent instructions too. On the hub host, stop
the hub with `dacq service uninstall hub` when the fleet no longer needs it.
