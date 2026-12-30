# Fleet dashboard

Run `dacq dashboard` on any Windows or Linux machine where `dacq status` shows your fleet.
The command opens [the dashboard](http://127.0.0.1:8787/) in your browser. Keep the terminal
open and press Ctrl-C to stop. The hub and other machines need no changes. Without a fleet,
the page shows just the local daemon.

Select a project to see its jobs across machines, or choose **Queued** to see what is waiting
and why. **Active** includes jobs that have a slot and are still starting. For those jobs,
elapsed time counts from the request. Once the command runs, it counts from launch.
The hub reports up to 50 jobs per machine and the first 50 awaiting placement.
The page refreshes every five seconds while visible, and elapsed times count up every second in
between. They stop while updates are paused or the connection is lost. Pausing updates affects
only this tab.

- Try `dacq dashboard --demo` or open [the sample](../src/cli/dashboard/index.html) directly
  in a browser. Both use simulated data and work without a daemon.
- Use `--no-open` on a headless host, and `--port 8788` to choose another port.

## Label a run

Name the feature and what should happen or what you are building. Both `run` and `submit` accept these options.

```
dacq run --purpose "Verify login locks after five failed attempts" -- npm test
dacq run --offload --project storefront --purpose "Check that cart totals include tax" -- npm test
```

dacq uses the main checkout's folder name even in a subdirectory or linked Git worktree.
Outside Git it uses the working folder. Use `--project` for a clearer name, up to 48 characters.
Keep `--purpose` to one line of at most 80 characters. Both fields are public to dashboard
viewers and can appear in job history. Leave out secrets, paths and private details.

Labels need v0.2.0 or later on every machine and the hub. Older versions leave out
labels or show only the number of jobs waiting for placement. After upgrading the CLI, refresh
your agent rules with `dacq agents install` to ask agents to supply a purpose in the same call.
There is no separate summarization request. The dashboard recognizes common tasks such as
tests, builds and lint checks even if the agent leaves out the purpose. It never displays
script names or arguments to fill in a missing description.

## Open it on another device

On your chosen host, run these commands in separate terminals. If you change the port,
use the same port in both commands.

```
dacq dashboard --no-open
tailscale serve http://127.0.0.1:8787
```

Bookmark the private HTTPS address printed by Tailscale Serve on your phone or computer.
Use a host with an available Serve endpoint and restrict access with your tailnet policy.
The viewer has no separate login. Anyone with access to that endpoint or to the host's
loopback interface can see machine names, resource usage, project names, purposes and program
names. dacq omits command arguments, directory paths, environment variables and job output.
Keep it private. Do not use Tailscale Funnel.
