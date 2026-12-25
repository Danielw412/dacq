//go:build !windows

package ipc

import (
	"context"
	"errors"
	"net"

	"github.com/Danielw412/dacq/internal/config"
)

func endpoint(p config.Paths) string { return p.Run + "/dacq.sock" }

func listen(string) (net.Listener, error)            { return nil, errors.ErrUnsupported }
func dial(context.Context, string) (net.Conn, error) { return nil, ErrNotRunning }
