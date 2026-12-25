# dacq

Distributed Agent Compute Queue: a small job queue for machines that run several coding agents.

Put `dacq run --` in front of a heavy command. It starts when the machine has room, with the same
output and exit code. With `--offload`, it may run on an idle machine on your Tailscale network.

```
dacq run -- npm test
dacq run --offload -- npm test
dacq status
dacq pause --for 1h "benchmarks"
```

Under construction. See [docs/DESIGN.md](docs/DESIGN.md).
