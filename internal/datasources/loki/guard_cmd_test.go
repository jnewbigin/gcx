package loki_test

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/grafana/gcx/internal/agent"
	dsloki "github.com/grafana/gcx/internal/datasources/loki"
	"github.com/grafana/gcx/internal/gcxerrors"
	"github.com/grafana/gcx/internal/providers"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// execGuardedCmd runs a Loki command against the fake Grafana with the test-only
// policy override pointing at a policy server serving policyJSON. It returns
// stdout, stderr, the command error, and how many real (non-stats) query
// requests reached Grafana.
func execGuardedCmd(t *testing.T, agentMode bool, policyJSON string, newCmd func(*providers.ConfigLoader) *cobra.Command, use string, args ...string) (string, string, int, error) {
	t.Helper()

	policySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(policyJSON))
	}))
	defer policySrv.Close()
	dsloki.SetPolicyURLOverride(t, policySrv.URL)

	prev := agent.IsAgentMode()
	agent.SetFlag(agentMode)
	t.Cleanup(func() { agent.SetFlag(prev) })

	var indexStatsRequests, queryRequests int
	srv := newGuardTestServer(t, &indexStatsRequests, &queryRequests)
	defer srv.Close()

	loader := &providers.ConfigLoader{}
	loader.SetConfigFile(writeGuardTestConfig(t, srv.URL))

	root := &cobra.Command{Use: "test", SilenceUsage: true, SilenceErrors: true}
	root.AddCommand(newCmd(loader))
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(append([]string{use}, args...))

	err := root.Execute()
	return stdout.String(), stderr.String(), queryRequests, err
}

const (
	enforcePolicy = `{"status":"success","data":{"mode":"enforce","maxBytes":1073741824,"maxRangeSeconds":86400,"source":"tenant"}}`
	shadowPolicy  = `{"status":"success","data":{"mode":"shadow","maxBytes":1073741824,"maxRangeSeconds":86400,"source":"tenant"}}`
)

func TestGuardedCmds_BlockOverBudgetBeforeTheQueryRuns(t *testing.T) {
	for name, tc := range map[string]struct {
		newCmd func(*providers.ConfigLoader) *cobra.Command
		use    string
		expr   string
	}{
		"query":   {dsloki.QueryCmd, "query", `{app="foo"}`},
		"metrics": {dsloki.MetricsCmd, "metrics", `rate({app="foo"}[5m])`},
	} {
		t.Run(name, func(t *testing.T) {
			stdout, _, queries, err := execGuardedCmd(t, true, enforcePolicy, tc.newCmd, tc.use, "-d", "loki-uid", tc.expr, "--since", "1h")

			var de gcxerrors.DetailedError
			require.ErrorAs(t, err, &de)
			assert.Equal(t, gcxerrors.SummaryQueryBlocked, de.Summary)
			assert.Contains(t, de.Details, "5.6 GiB")
			assert.Empty(t, stdout, "a blocked query must not write a result to stdout")
			assert.Zero(t, queries, "the real query must not run")
		})
	}
}

func TestGuardedCmd_ShadowModeRunsTheQuery(t *testing.T) {
	stdout, _, queries, err := execGuardedCmd(t, true, shadowPolicy, dsloki.QueryCmd, "query", "-d", "loki-uid", `{app="foo"}`, "--since", "1h")
	require.NoError(t, err)
	assert.NotEmpty(t, stdout)
	assert.Positive(t, queries)
}

func TestGuardedCmd_WithinBudgetRunsAndKeepsStderrQuiet(t *testing.T) {
	policy := `{"status":"success","data":{"mode":"enforce","maxBytes":10737418240,"maxRangeSeconds":86400}}`
	stdout, stderr, queries, err := execGuardedCmd(t, true, policy, dsloki.QueryCmd, "query", "-d", "loki-uid", `{app="foo"}`, "--since", "1h")
	require.NoError(t, err)
	assert.NotEmpty(t, stdout)
	assert.Empty(t, stderr, "an allowed query adds no output")
	assert.Positive(t, queries)
}

func TestGuardedCmd_UnparseableQueryIsLeftForLokiToReject(t *testing.T) {
	for name, agentMode := range map[string]bool{"terminal": false, "agent mode": true} {
		t.Run(name, func(t *testing.T) {
			_, stderr, queries, err := execGuardedCmd(t, agentMode, enforcePolicy, dsloki.QueryCmd, "query", "-d", "loki-uid", `not logql`, "--since", "1h")
			require.NoError(t, err)
			assert.NotContains(t, stderr, "could not estimate")
			assert.Positive(t, queries, "the query must reach Loki")
		})
	}
}

func TestGuardedCmds_ForceBypassesTheGuard(t *testing.T) {
	for name, tc := range map[string]struct {
		newCmd func(*providers.ConfigLoader) *cobra.Command
		use    string
		expr   string
	}{
		"query":   {dsloki.QueryCmd, "query", `{app="foo"}`},
		"metrics": {dsloki.MetricsCmd, "metrics", `rate({app="foo"}[5m])`},
	} {
		t.Run(name, func(t *testing.T) {
			// Control: the same invocation without --force is blocked.
			_, _, queries, err := execGuardedCmd(t, true, enforcePolicy, tc.newCmd, tc.use, "-d", "loki-uid", tc.expr, "--since", "1h")
			require.Error(t, err)
			assert.Zero(t, queries)

			stdout, _, queries, err := execGuardedCmd(t, true, enforcePolicy, tc.newCmd, tc.use, "-d", "loki-uid", tc.expr, "--since", "1h", "--force")
			require.NoError(t, err)
			assert.NotEmpty(t, stdout)
			assert.Positive(t, queries, "--force must let the real query run")
		})
	}
}

// The fake Grafana answers the tail request without a WebSocket upgrade, so a
// tail that gets past the guard fails with "Endpoint not available"; that
// failure proves the guard let it through.
func TestGuardedTailCmd(t *testing.T) {
	for name, tc := range map[string]struct {
		args        []string
		wantSummary string
		wantStats   bool
		wantTail    bool
	}{
		"wide selector is blocked without an index/stats estimate": {
			args:        []string{`{app=~".+"}`},
			wantSummary: gcxerrors.SummaryQueryBlocked,
		},
		"selective selector runs without an index/stats estimate": {
			args:        []string{`{app="foo"}`},
			wantSummary: gcxerrors.SummaryEndpointNotAvailable,
			wantTail:    true,
		},
		"replay window over budget is blocked": {
			args:        []string{`{app="foo"}`, "--since", "1h"},
			wantSummary: gcxerrors.SummaryQueryBlocked,
			wantStats:   true,
		},
		"force bypasses the guard": {
			args:        []string{`{app=~".+"}`, "--since", "1h", "--force"},
			wantSummary: gcxerrors.SummaryEndpointNotAvailable,
			wantTail:    true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			stdout, _, stats, tails, err := execGuardedTailCmd(t, append([]string{"-d", "loki-uid"}, tc.args...)...)

			var de gcxerrors.DetailedError
			require.ErrorAs(t, err, &de)
			assert.Equal(t, tc.wantSummary, de.Summary)
			assert.Equal(t, tc.wantStats, stats > 0, "index/stats requests: %d", stats)
			assert.Equal(t, tc.wantTail, tails > 0, "tail requests: %d", tails)
			assert.Empty(t, stdout)
		})
	}
}

// execGuardedTailCmd runs the tail command in agent mode under an enforcing
// policy. It returns stdout, stderr, the number of index/stats and tail
// requests that reached Grafana, and the command error.
func execGuardedTailCmd(t *testing.T, args ...string) (string, string, int, int, error) {
	t.Helper()

	policySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(enforcePolicy))
	}))
	defer policySrv.Close()
	dsloki.SetPolicyURLOverride(t, policySrv.URL)

	prev := agent.IsAgentMode()
	agent.SetFlag(true)
	t.Cleanup(func() { agent.SetFlag(prev) })

	var indexStatsRequests, tailRequests int
	srv := newGuardTestServer(t, &indexStatsRequests, &tailRequests)
	defer srv.Close()

	loader := &providers.ConfigLoader{}
	loader.SetConfigFile(writeGuardTestConfig(t, srv.URL))

	root := &cobra.Command{Use: "test", SilenceUsage: true, SilenceErrors: true}
	root.AddCommand(dsloki.TailCmd(loader))
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(append([]string{"tail"}, args...))

	err := root.Execute()
	return stdout.String(), stderr.String(), indexStatsRequests, tailRequests, err
}

func TestGuardedTailCmd_ShouldGuardTheReplayOfEachReconnect(t *testing.T) {
	policySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(enforcePolicy))
	}))
	defer policySrv.Close()
	dsloki.SetPolicyURLOverride(t, policySrv.URL)

	prev := agent.IsAgentMode()
	agent.SetFlag(true)
	t.Cleanup(func() { agent.SetFlag(prev) })

	var indexStatsRequests, otherRequests int
	var tailRequests atomic.Int32
	grafana := newGuardTestServer(t, &indexStatsRequests, &otherRequests)
	defer grafana.Close()
	// The first tail connection is accepted and then dropped, so the command
	// has to reconnect; the fake index/stats estimate is over budget.
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/loki/api/v1/tail") {
			grafana.Config.Handler.ServeHTTP(w, r)
			return
		}
		tailRequests.Add(1)
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		_ = conn.Close()
	}))
	defer srv.Close()

	loader := &providers.ConfigLoader{}
	loader.SetConfigFile(writeGuardTestConfig(t, srv.URL))
	root := &cobra.Command{Use: "test", SilenceUsage: true, SilenceErrors: true}
	root.AddCommand(dsloki.TailCmd(loader))
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&bytes.Buffer{})
	root.SetArgs([]string{"tail", "-d", "loki-uid", `{app="foo"}`})

	err := root.Execute()

	emitted, ok := errors.AsType[*gcxerrors.EmittedError](err)
	require.True(t, ok, "want an emitted error, got %v", err)
	assert.Equal(t, gcxerrors.ExitGeneralError, emitted.Code)
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	assert.Contains(t, lines[len(lines)-1], `"type":"gcx.stream_end","schema_version":"1","ok":false,"error":{"summary":"Query blocked"`)
	assert.Equal(t, 1, indexStatsRequests, "the reconnect, not the first connection, estimates its replay")
	assert.Equal(t, int32(1), tailRequests.Load(), "a blocked reconnect must not dial")
}

func TestGuardedCmd_AutoApproveDoesNotBypassTheGuard(t *testing.T) {
	t.Setenv("GCX_AUTO_APPROVE", "true")
	_, _, queries, err := execGuardedCmd(t, true, enforcePolicy, dsloki.QueryCmd, "query", "-d", "loki-uid", `{app="foo"}`, "--since", "1h")
	var de gcxerrors.DetailedError
	require.ErrorAs(t, err, &de)
	assert.Equal(t, gcxerrors.SummaryQueryBlocked, de.Summary)
	assert.Zero(t, queries, "GCX_AUTO_APPROVE approves deletes, not expensive queries")
}
