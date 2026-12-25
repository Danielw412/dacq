# Working on dacq

Read `docs/DESIGN.md` first. It is the contract between packages.

## Rules

- **Three dependencies**, listed in the design. Ask before adding another.
- **Every package has one owner at a time.** Need something from another package? Use its interface
  and a fake. To change a shared type in `internal/proto` or another package's exported API, tell the
  lead first; additive fields are fine if you mention them in the PR.
- **Test with `DACQ_HOME` set to a temp dir.** Never touch the real config, install a real service or
  edit real agent instruction files (`~/.claude`, `~/.codex`, `~/.gemini`) from a test or by hand.
- **Clean up.** Tests leave no processes, sockets or temp files. Stop only what you started, by PID.
- Bug fixes come with a test that failed before.
- Comments explain why. Messages to users are short, plain and say what to do next.

## Checks

These machines are shared and small. Keep builds narrow:

```
gofmt -l .                          # prints nothing
go vet ./...
GOOS=windows go vet ./...           # and GOOS=linux from Windows
GOFLAGS=-p=2 go test ./...
GOFLAGS=-p=2 go test -race ./internal/yourpkg/...   # Linux only, needs gcc
```

Run the package you are editing while you work, and everything once before a PR.

Go 1.27 on each machine: lapless `~/.local/bin/go`; linuxbox `/usr/bin/go` (fetches the right
toolchain itself); Windows `C:\Users\techadmin\AppData\Local\Programs\go\bin\go.exe`, which is not on
PATH.

## Pull requests

One branch and one PR per workstream, against `main`, conventional commit titles. The lead reviews and
merges. CI must be green on Linux and Windows.
