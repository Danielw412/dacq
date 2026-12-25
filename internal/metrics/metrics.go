// Package metrics reads how busy this machine is.
package metrics

import (
	"runtime"
	"time"

	"github.com/Danielw412/dacq/internal/proto"
)

// Sampler takes readings. CPU idle covers the time since the previous call, so keep one Sampler and
// call it regularly. A reading must cost well under a millisecond of CPU and start no process.
type Sampler interface {
	Sample() (proto.Metrics, error)
}

func New() Sampler { return newSampler() }

// unknown is the reading of a platform without an implementation. The scheduler treats negative
// values as "no information" and falls back to slots alone.
type unknown struct{}

func (unknown) Sample() (proto.Metrics, error) {
	return proto.Metrics{At: time.Now(), CPUs: runtime.NumCPU(), CPUIdle: -1, MemTotal: -1, MemAvailable: -1, MemPressure: -1, TempC: -1}, nil
}
