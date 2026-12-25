// Package workspace copies a dirty git working tree to another machine and keeps warm checkouts there.
package workspace

import (
	"context"
	"errors"
	"io"

	"github.com/Danielw412/dacq/internal/config"
)

// ErrUnsupported means this tree cannot be sent, such as one with submodules. Its message says why.
// The caller runs the job locally.
var ErrUnsupported = errors.New("this workspace cannot be sent to another machine")

// Source is the caller's working tree, on the origin.
type Source struct {
	RepoID string // same for every clone of a repository, on every machine
	Root   string // absolute
	RelDir string // the job's directory inside Root, slash separated, "." for the root
	// Recent holds HEAD's latest ancestors, newest first, so the worker can say what it has.
	Recent []string
}

// Snapshot names the exact tree a job runs on.
type Snapshot struct {
	RepoID string `json:"repo_id"`
	Commit string `json:"commit"` // synthetic commit holding the dirty tree
	RelDir string `json:"rel_dir"`
}

// Open inspects the repository around dir. It changes nothing.
func Open(ctx context.Context, dir string) (Source, error) { return Source{}, ErrUnsupported }

// Pack writes the snapshot of the working tree to w as a thin pack against have, which is a subset of
// Recent. The user's index, refs, objects and files stay untouched.
func (s Source) Pack(ctx context.Context, have []string, w io.Writer) (Snapshot, error) {
	return Snapshot{}, ErrUnsupported
}

// Cache holds a worker's mirrors and warm trees.
type Cache interface {
	// Have returns which of these commits the mirror of repoID already holds.
	Have(ctx context.Context, repoID string, commits []string) ([]string, error)
	// Receive stores a pack made by Source.Pack.
	Receive(ctx context.Context, repoID string, pack io.Reader) error
	// Checkout claims a warm tree, moves it to snap and runs dependency setup if needed, reporting
	// progress to log. It waits if every tree is busy.
	Checkout(ctx context.Context, snap Snapshot, log io.Writer) (Tree, error)
	// Warm lists repositories with a ready tree.
	Warm() []string
}

// Tree is a checkout claimed by one job.
type Tree interface {
	Root() string
	Dir() string // Root joined with the snapshot's RelDir
	// Collect writes files matching globs as a tar stream, relative to Root.
	Collect(ctx context.Context, globs []string, w io.Writer) error
	Release() error
}

// OpenCache uses dir for storage, within the limits in w.
func OpenCache(dir string, w config.Work) (Cache, error) { return nil, errors.ErrUnsupported }

// Extract unpacks a Collect stream under root, refusing anything that would land outside it.
func Extract(r io.Reader, root string) error { return errors.ErrUnsupported }

// Rewrite returns a writer that replaces the path from with to, also when it is split across writes.
// Close flushes; it does not close w.
func Rewrite(w io.Writer, from, to string) io.WriteCloser { return nopCloser{w} }

type nopCloser struct{ io.Writer }

func (nopCloser) Close() error { return nil }
