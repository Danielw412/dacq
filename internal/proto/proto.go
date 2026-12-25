// Package proto holds the types shared by the client, the daemon and the hub.
// Everything here crosses a process boundary: add fields freely, never change the meaning of one.
package proto

import "time"

// Version is sent as the Dacq-Protocol header. Peers with another major version are refused.
const Version = 1

// Exit codes that dacq itself uses. See docs/DESIGN.md.
const (
	ExitStillQueued    = 75
	ExitInfrastructure = 76
	ExitTimeLimit      = 124
	ExitUsage          = 125
	ExitCancelled      = 130
)

// EnvJob is set to the job ID in the environment of every job. Its presence means "already admitted".
const EnvJob = "DACQ_JOB"

type Class string

const (
	ClassAuto  Class = ""
	ClassHeavy Class = "heavy"
	ClassLight Class = "light"
)

type State string

const (
	StateQueued    State = "queued"
	StateParked    State = "parked" // client left with exit 75; place kept
	StateRunning   State = "running"
	StateExited    State = "exited"
	StateCancelled State = "cancelled"
	StateExpired   State = "expired" // parked too long
	StateLost      State = "lost"    // its process or node vanished
)

// Done reports whether a job in this state will never change again.
func (s State) Done() bool {
	switch s {
	case StateExited, StateCancelled, StateExpired, StateLost:
		return true
	}
	return false
}

// JobSpec is what a caller asks for.
type JobSpec struct {
	Argv []string `json:"argv"`
	Dir  string   `json:"dir"` // absolute, on the node that receives the spec
	// Env is the full environment for submitted jobs. Leases leave it empty: the client runs those.
	Env       []string      `json:"env,omitempty"`
	Class     Class         `json:"class,omitempty"`
	Weight    int           `json:"weight,omitempty"`    // heavy slots; 0 means 1
	MemBytes  int64         `json:"mem_bytes,omitempty"` // 0 means learned or default
	LockKey   string        `json:"lock_key,omitempty"`
	Session   string        `json:"session,omitempty"` // agent session, part of a parked ticket's identity
	TimeLimit time.Duration `json:"time_limit,omitempty"`
	Offload   bool          `json:"offload,omitempty"`
	Require   Requirements  `json:"require,omitzero"`
	Pull      []string      `json:"pull,omitempty"`
}

// Requirements restrict which node may run a job. Zero values match anything.
type Requirements struct {
	Node  string   `json:"node,omitempty"`
	OS    string   `json:"os,omitempty"`
	Arch  string   `json:"arch,omitempty"`
	Tools []string `json:"tools,omitempty"`
}

type Job struct {
	ID       string    `json:"id"`
	Spec     JobSpec   `json:"spec"`
	State    State     `json:"state"`
	Class    Class     `json:"class"` // resolved, never ClassAuto
	Budget   int64     `json:"budget_bytes"`
	Position int       `json:"position,omitempty"` // 1 is next; 0 when not queued
	Reason   string    `json:"reason,omitempty"`   // why it waits, for people
	Origin   string    `json:"origin,omitempty"`   // node that asked, for remote jobs
	Node     string    `json:"node,omitempty"`     // node that runs it, for offloaded jobs
	Tree     *TreeRef  `json:"tree,omitempty"`
	Created  time.Time `json:"created"`
	Started  time.Time `json:"started,omitzero"`
	Ended    time.Time `json:"ended,omitzero"`
	ExitCode int       `json:"exit_code"`
	Usage    Usage     `json:"usage,omitzero"`
}

// TreeRef names a process tree so that a reused PID is never mistaken for it.
type TreeRef struct {
	PID int `json:"pid"`
	// StartTime is an opaque OS value: clock ticks since boot on Linux, FILETIME on Windows.
	StartTime uint64 `json:"start_time"`
}

type Usage struct {
	PeakRSS int64         `json:"peak_rss_bytes"` // whole tree
	CPU     time.Duration `json:"cpu"`
}

// LeaseRequest is the body of POST /v1/lease.
type LeaseRequest struct {
	Spec    JobSpec       `json:"spec"`
	MaxWait time.Duration `json:"max_wait,omitempty"` // 0 means wait forever
}

type EventType string

const (
	EventQueued    EventType = "queued"
	EventGranted   EventType = "granted"
	EventParked    EventType = "parked" // max wait reached; stream ends
	EventCancelled EventType = "cancelled"
	EventKeepalive EventType = "keepalive"
	EventError     EventType = "error"

	// Only on POST /v1/offload streams.
	EventStdout   EventType = "stdout"
	EventStderr   EventType = "stderr"
	EventFinished EventType = "finished" // Job holds the result; stream ends
	EventLocal    EventType = "local"    // nothing started; take a lease and run it yourself
)

// Event is one NDJSON line of a lease or offload stream.
type Event struct {
	Type     EventType `json:"type"`
	JobID    string    `json:"job_id,omitempty"`
	Position int       `json:"position,omitempty"`
	Reason   string    `json:"reason,omitempty"`
	Error    string    `json:"error,omitempty"`
	Data     []byte    `json:"data,omitempty"` // output bytes, for stdout and stderr
	Job      *Job      `json:"job,omitempty"`  // for finished
}

type StartedRequest struct {
	Tree TreeRef `json:"tree"`
}

type FinishedRequest struct {
	ExitCode int   `json:"exit_code"`
	Usage    Usage `json:"usage"`
}

// ErrorResponse is the body of every non-2xx reply.
type ErrorResponse struct {
	Error string `json:"error"`
}

// Metrics is one reading of a machine. Unknown values are negative, so that zero is a real reading.
type Metrics struct {
	At           time.Time `json:"at"`
	CPUs         int       `json:"cpus"`
	CPUIdle      float64   `json:"cpu_idle_pct"` // since the previous reading
	MemTotal     int64     `json:"mem_total_bytes"`
	MemAvailable int64     `json:"mem_available_bytes"`
	MemPressure  float64   `json:"mem_pressure_pct"` // PSI "some avg10"; -1 on Windows
	TempC        float64   `json:"temp_c"`           // CPU package; -1 if unreadable
}

type NodeStatus struct {
	Name         string   `json:"name"`
	Version      string   `json:"version"`
	OS           string   `json:"os"`
	Arch         string   `json:"arch"`
	Tools        []string `json:"tools,omitempty"` // "node24", "go", "cargo"
	AcceptRemote bool     `json:"accept_remote"`
	Addr         string   `json:"addr,omitempty"` // host:port of its network listener
	HeavySlots   int      `json:"heavy_slots"`
	LightSlots   int      `json:"light_slots"`
	HeavyUsed    int      `json:"heavy_used"`
	LightUsed    int      `json:"light_used"`
	Metrics      Metrics  `json:"metrics"`
	Jobs         []Job    `json:"jobs,omitempty"`       // queued and running
	WarmRepos    []string `json:"warm_repos,omitempty"` // workspace repo IDs
}

type Heartbeat struct {
	Node NodeStatus `json:"node"`
}

// NodeState is the hub's view of one node.
type NodeState struct {
	Node     NodeStatus `json:"node"`
	LastSeen time.Time  `json:"last_seen"`
	Online   bool       `json:"online"`
}

type Fleet struct {
	Hub    string      `json:"hub"`
	Nodes  []NodeState `json:"nodes"`
	Queued int         `json:"queued"` // length of the global queue
}

// PlaceRequest is the body of POST /v1/hub/place.
type PlaceRequest struct {
	Origin   string       `json:"origin"`
	Require  Requirements `json:"require"`
	Class    Class        `json:"class"`
	Weight   int          `json:"weight"`
	MemBytes int64        `json:"mem_bytes"`
	RepoID   string       `json:"repo_id,omitempty"`
}

type PlaceResponse struct {
	ID    string `json:"id"`
	Local bool   `json:"local"` // run on the origin
	Node  string `json:"node,omitempty"`
	Addr  string `json:"addr,omitempty"`
}
