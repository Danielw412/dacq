// Package ipc connects local clients to the daemon: a Unix socket, or a named pipe on Windows. Only
// the current user can connect.
package ipc

import (
	"context"
	"errors"
	"net"

	"github.com/Danielw412/dacq/internal/config"
)

// ErrNotRunning means nothing listens at the endpoint. Clients then run commands unqueued.
var ErrNotRunning = errors.New("the dacq daemon is not running")

// ErrInUse means another daemon already listens there.
var ErrInUse = errors.New("a dacq daemon is already running")

// Listen creates the endpoint. It replaces a stale socket, never a live one.
func Listen(p config.Paths) (net.Listener, error) { return listen(endpoint(p)) }

// Dial connects to the daemon. The error wraps ErrNotRunning when there is none.
func Dial(ctx context.Context, p config.Paths) (net.Conn, error) { return dial(ctx, endpoint(p)) }

// Endpoint is the address, for messages to people. With DACQ_HOME set it differs per home, so tests
// never meet the real daemon.
func Endpoint(p config.Paths) string { return endpoint(p) }
