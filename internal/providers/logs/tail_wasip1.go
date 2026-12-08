package logs

import "github.com/grafana/gcx/internal/signals"

// tailCommands is empty in wasip1 builds: the guest has no sockets, and its
// host transport carries HTTP requests, not the WebSocket a tail needs.
func tailCommands() []signals.CommandSpec {
	return nil
}
