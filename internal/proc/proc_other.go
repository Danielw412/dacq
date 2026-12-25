//go:build !linux && !windows

package proc

import "github.com/Danielw412/dacq/internal/proto"

func start(Spec) (Process, error)          { return nil, ErrUnsupported }
func alive(proto.TreeRef) bool             { return false }
func treeRSS(proto.TreeRef) (int64, error) { return 0, ErrUnsupported }
func killTree(proto.TreeRef) error         { return ErrUnsupported }
