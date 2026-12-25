// Package proc starts a command so that its whole process tree can be measured and killed.
package proc

import (
	"errors"
	"io"

	"github.com/Danielw412/dacq/internal/proto"
)

// ErrUnsupported is returned by platforms that have no implementation yet.
var ErrUnsupported = errors.New("proc: not supported on this platform")

type Spec struct {
	Argv []string
	Dir  string
	Env  []string // full environment; nil means this process's own
	// Stdin, Stdout and Stderr behave as in os/exec: an *os.File is handed to the child as is, which
	// keeps terminals working.
	Stdin          io.Reader
	Stdout, Stderr io.Writer
	LowPriority    bool
}

type Result struct {
	ExitCode int // 128+n when a signal n ended it on Unix
	Usage    proto.Usage
}

// Process is a running tree. Its methods may be called from any goroutine.
type Process interface {
	Tree() proto.TreeRef
	// Wait returns once the command has exited and any leftover children are dead. Only a failure to
	// observe the command is an error; a non-zero exit is not.
	Wait() (Result, error)
	// RSS is the tree's current resident memory.
	RSS() (int64, error)
	// Interrupt asks the tree to stop, as Ctrl-C would.
	Interrupt() error
	// Kill ends the tree: politely, then by force after a grace period. It is safe to call twice.
	Kill() error
}

// Start runs spec. The child inherits nothing it was not given.
func Start(spec Spec) (Process, error) { return start(spec) }

// Alive reports whether any process of a tree started earlier, perhaps by another dacq process,
// still runs. A reused PID counts as not alive.
func Alive(t proto.TreeRef) bool { return alive(t) }

// TreeRSS is the resident memory of a tree this process did not start.
func TreeRSS(t proto.TreeRef) (int64, error) { return treeRSS(t) }

// KillTree kills a tree this process did not start. A tree that is already gone is not an error.
func KillTree(t proto.TreeRef) error { return killTree(t) }
