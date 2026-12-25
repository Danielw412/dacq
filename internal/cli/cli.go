// Package cli is the command line. Each command lives in its own file.
package cli

import (
	"fmt"
	"io"
	"os"

	"github.com/Danielw412/dacq/internal/proto"
)

// Env is what a command may touch, so tests can replace it.
type Env struct {
	Stdin          io.Reader
	Stdout, Stderr io.Writer
}

type command struct {
	name, summary string
	run           func(Env, []string) int
}

var commands = []command{
	{"run", "wait for room, then run a command", cmdRun},
	{"submit", "queue a command in the background and print its ID", cmdSubmit},
	{"wait", "wait for a submitted job and exit with its code", cmdWait},
	{"logs", "print a submitted job's output", cmdLogs},
	{"cancel", "stop a job", cmdCancel},
	{"status", "show what is running and waiting", cmdStatus},
	{"doctor", "check that dacq works here", cmdDoctor},
	{"agents", "teach coding agents to use dacq", cmdAgents},
	{"service", "start the daemon at login", cmdService},
	{"daemon", "run this machine's queue", cmdDaemon},
	{"hub", "run the fleet's hub", cmdHub},
	{"token", "create or import the fleet token", cmdToken},
}

// Main runs one command and returns the exit code.
func Main(args []string) int {
	return dispatch(Env{os.Stdin, os.Stdout, os.Stderr}, args)
}

func dispatch(e Env, args []string) int {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		usage(e.Stdout)
		return 0
	}
	if args[0] == "version" || args[0] == "--version" {
		fmt.Fprintln(e.Stdout, "dacq", Version())
		return 0
	}
	for _, c := range commands {
		if c.name == args[0] {
			return c.run(e, args[1:])
		}
	}
	return fail(e, "unknown command %q; `dacq help` lists them", args[0])
}

// fail reports a mistake that kept dacq from running anything.
func fail(e Env, format string, a ...any) int {
	fmt.Fprintf(e.Stderr, "dacq: "+format+"\n", a...)
	return proto.ExitUsage
}

func usage(w io.Writer) {
	fmt.Fprint(w, "dacq queues heavy commands so that several agents can share a machine.\n\n  dacq run -- npm test\n\nCommands:\n")
	for _, c := range commands {
		fmt.Fprintf(w, "  %-8s %s\n", c.name, c.summary)
	}
	fmt.Fprintf(w, "  %-8s %s\n", "version", "print the version")
}
