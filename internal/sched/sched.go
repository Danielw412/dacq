// Package sched decides which job starts next. It does no I/O, starts no goroutines and reads no
// clock: time and metrics are arguments. See "Scheduler" in the design for the rules.
package sched

import (
	"time"

	"github.com/Danielw412/dacq/internal/config"
	"github.com/Danielw412/dacq/internal/proto"
)

// Item is a job as the scheduler sees it.
type Item struct {
	ID      string
	Class   proto.Class // heavy or light, already resolved
	Weight  int
	Budget  int64
	LockKey string
}

// Wait explains why a queued job has not started.
type Wait struct {
	Position int
	Reason   string
}

// Scheduler is not safe for concurrent use; the daemon owns it under one lock.
type Scheduler interface {
	Add(now time.Time, it Item)
	// Park keeps a job's place but skips it until Unpark.
	Park(now time.Time, id string)
	Unpark(id string)
	// Adopt records a job that is already running, after a daemon restart.
	Adopt(now time.Time, it Item)
	// Remove forgets a job, whether queued or running.
	Remove(id string)
	// SetRSS reports a running job's current memory.
	SetRSS(id string, rss int64)
	// Tick returns the jobs to start now, in order, and counts them as running from here on.
	Tick(now time.Time, m proto.Metrics) []string
	// Expired lists parked jobs older than the TTL. The caller removes them.
	Expired(now time.Time) []string
	// Waiting describes every queued job as of the last Tick.
	Waiting() map[string]Wait
	Used() (heavy, light int)
}

// New returns the scheduler for these limits.
func New(q config.Queue) Scheduler { panic("sched: not implemented") }
