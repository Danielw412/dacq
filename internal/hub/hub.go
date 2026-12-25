// Package hub joins machines into a fleet: the hub itself, the heartbeat each node sends, the network
// listener that accepts remote jobs, and the Router that sends them.
package hub

import (
	"time"

	"github.com/Danielw412/dacq/internal/proto"
)

// Decision is where a job goes. Wait means nothing fits yet: keep it in the global queue.
type Decision struct {
	Node   string
	Local  bool
	Wait   bool
	Reason string
}

// Place picks a node. It is pure: same fleet, same request, same answer. pending counts jobs placed on
// a node that its last heartbeat does not show yet.
func Place(now time.Time, nodes []proto.NodeState, pending map[string]int, req proto.PlaceRequest) Decision {
	return Decision{Local: true, Reason: "placement is not implemented"}
}
