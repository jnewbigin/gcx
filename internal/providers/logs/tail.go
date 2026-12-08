//go:build !wasip1

package logs

import (
	dsloki "github.com/grafana/gcx/internal/datasources/loki"
	"github.com/grafana/gcx/internal/signals"
)

// tailCommands returns the logs tail command, which needs an outbound
// WebSocket connection.
func tailCommands() []signals.CommandSpec {
	return []signals.CommandSpec{
		{
			Build:     dsloki.TailCmd,
			TokenCost: "large",
			LLMHint:   `gcx logs tail -d abc123 '{job="grafana"} |= "error"' -o json`,
			Example: `
  # Follow new lines using configured default datasource
  gcx logs tail '{job="varlogs"}'

  # Follow errors with an explicit datasource UID
  gcx logs tail -d abc123 '{job="varlogs"} |= "error"'

  # Replay the last 5 minutes first, then follow
  gcx logs tail -d abc123 '{job="varlogs"}' --since 5m

  # Raw line bodies only
  gcx logs tail -d abc123 '{job="varlogs"}' -o raw

  # One JSON object per line
  gcx logs tail -d abc123 '{job="varlogs"}' -o json`,
		},
	}
}
