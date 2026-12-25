// Package daemon is the per-machine agent: it owns the local queue and serves the local API.
package daemon

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/Danielw412/dacq/internal/config"
	"github.com/Danielw412/dacq/internal/proto"
)

// Router places offloadable jobs on other nodes. The hub package provides it; a daemon without a
// [fleet] section has none.
type Router interface {
	// Run places spec somewhere, relays its output to out, and returns the finished job.
	// It returns ErrRunLocally when no other node should or could run it and nothing has started.
	Run(ctx context.Context, spec proto.JobSpec, out Output) (proto.Job, error)
	Fleet(ctx context.Context) (proto.Fleet, error)
}

// Output receives a remote job's progress.
type Output interface {
	Event(proto.Event)
	Stdout([]byte) error
	Stderr([]byte) error
}

// ErrRunLocally means the job has not started anywhere and belongs in the local queue.
var ErrRunLocally = errors.New("run locally")

// Prepare gets a job's directory ready, such as checking out a workspace and installing packages. It
// runs once the job is admitted, inside its slot, because it can be as heavy as the job itself. log
// joins the job's stderr. release is called after the job ends, however it ends. An error means the
// command never started.
type Prepare func(ctx context.Context, log io.Writer) (dir string, release func(), err error)

// Queue is what the network side needs from the local queue. *Daemon implements it.
type Queue interface {
	// Submit queues a job that the daemon runs. prep may be nil.
	Submit(ctx context.Context, spec proto.JobSpec, origin string, prep Prepare) (proto.Job, error)
	Job(id string) (proto.Job, bool)
	Wait(ctx context.Context, id string) (proto.Job, error)
	// Logs copies a daemon-run job's output, framed so that stdout and stderr stay apart.
	Logs(ctx context.Context, id string, follow bool, out Output) error
	Cancel(id string) error
	Status() proto.NodeStatus
	// Changed is closed and replaced whenever a job starts or ends.
	Changed() <-chan struct{}
}

type Options struct {
	Config config.Config
	Paths  config.Paths
	Router Router // may be nil
}

// Daemon implements Queue. Handler serves the local API.
type Daemon struct{ opt Options }

func New(opt Options) (*Daemon, error) { return nil, errors.ErrUnsupported }

func (d *Daemon) Handler() http.Handler { return http.NotFoundHandler() }

// Run serves until ctx ends, then stops what it started.
func (d *Daemon) Run(ctx context.Context) error { return errors.ErrUnsupported }
