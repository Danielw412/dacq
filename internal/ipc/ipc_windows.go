package ipc

import (
	"context"
	"errors"
	"net"

	"github.com/Danielw412/dacq/internal/config"
)

func endpoint(config.Paths) string { return `\\.\pipe\dacq` }

func listen(string) (net.Listener, error)            { return nil, errors.ErrUnsupported }
func dial(context.Context, string) (net.Conn, error) { return nil, ErrNotRunning }
