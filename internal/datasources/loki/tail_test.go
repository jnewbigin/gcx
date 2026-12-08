package loki_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/grafana/gcx/internal/datasources/loki"
	"github.com/grafana/gcx/internal/gcxerrors"
	"github.com/grafana/gcx/internal/providers"
	"github.com/grafana/gcx/internal/testutils"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const tailFrame = `{"streams":[{"stream":{"app":"checkout"},"values":[` +
	`["1711893600000000000","payment declined"],["1711893601000000000","upstream timeout"]]}]}`

// lineWriter collects stdout and calls done once it holds want lines, so a
// test can end a tail as soon as its output has arrived.
type lineWriter struct {
	mu   sync.Mutex
	buf  bytes.Buffer
	want int
	done func()
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.buf.Write(p)
	if strings.Count(w.buf.String(), "\n") >= w.want {
		w.done()
	}
	return n, err
}

func (w *lineWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// newTailGrafana serves the datasource lookup and the tail endpoint. tail
// handles each tail request.
func newTailGrafana(t *testing.T, tail http.HandlerFunc) *providers.ConfigLoader {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/bootdata", "/apis/iam.grafana.app/v0alpha1/whoami":
			http.NotFound(w, r)
		case "/api/datasources/uid/loki-uid":
			_, _ = w.Write([]byte(`{"id":1,"uid":"loki-uid","name":"Loki","type":"loki"}`))
		case "/api/datasources/proxy/uid/loki-uid/loki/api/v1/tail":
			tail(w, r)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	loader := &providers.ConfigLoader{}
	loader.SetConfigFile(testutils.CreateTempFile(t, fmt.Sprintf(`current-context: test
contexts:
  test:
    grafana:
      server: %s
      token: test-token
      org-id: 1
`, server.URL)))
	return loader
}

// serveFrames upgrades the tail request, writes frames and holds the
// connection open until the client closes it.
func serveFrames(t *testing.T, frames ...string) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		defer conn.Close()
		for _, f := range frames {
			if err := conn.WriteMessage(websocket.TextMessage, []byte(f)); err != nil {
				t.Errorf("write frame: %v", err)
				return
			}
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}
}

// executeTail runs the tail command until stdout holds wantLines lines, then
// interrupts it the way Ctrl-C would. It returns stdout and the command error.
func executeTail(t *testing.T, loader *providers.ConfigLoader, wantLines int, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	root := &cobra.Command{Use: "test", SilenceUsage: true, SilenceErrors: true}
	root.AddCommand(loki.TailCmd(loader))
	stdout := &lineWriter{want: wantLines, done: cancel}
	root.SetOut(stdout)
	root.SetErr(&bytes.Buffer{})
	root.SetArgs(append([]string{"tail"}, args...))

	err := root.ExecuteContext(ctx)
	return stdout.String(), err
}

func TestTailCmd_StreamsUntilInterrupted(t *testing.T) {
	tests := map[string]struct {
		output      string
		wantLines   int
		want        string
		wantEmitted bool
	}{
		"text": {
			output:    "text",
			wantLines: 2,
			want: "2024-03-31T14:00:00Z {app=checkout} payment declined\n" +
				"2024-03-31T14:00:01Z {app=checkout} upstream timeout\n",
		},
		"raw": {
			output:    "raw",
			wantLines: 2,
			want:      "payment declined\nupstream timeout\n",
		},
		"json ends with a cancelled stream_end": {
			output:    "json",
			wantLines: 2,
			want: `{"type":"gcx.stream_event","schema_version":"1","event":"log","stream":{"app":"checkout"},"timestamp":"1711893600000000000","line":"payment declined"}` + "\n" +
				`{"type":"gcx.stream_event","schema_version":"1","event":"log","stream":{"app":"checkout"},"timestamp":"1711893601000000000","line":"upstream timeout"}` + "\n" +
				`{"type":"gcx.stream_end","schema_version":"1","ok":false,"error":{"summary":"Operation cancelled","details":"the tail was interrupted","exitCode":5}}` + "\n",
			wantEmitted: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			loader := newTailGrafana(t, serveFrames(t, tailFrame))

			stdout, err := executeTail(t, loader, tc.wantLines, "-d", "loki-uid", "-o", tc.output, `{app="checkout"}`)

			// The interrupt reaches main as a cancellation, which exits 5.
			require.ErrorIs(t, err, context.Canceled)
			emitted, isEmitted := errors.AsType[*gcxerrors.EmittedError](err)
			require.Equal(t, tc.wantEmitted, isEmitted)
			if isEmitted {
				assert.Equal(t, gcxerrors.ExitCancelled, emitted.Code)
			}
			assert.Equal(t, tc.want, stdout)
		})
	}
}

func TestTailCmd_RejectsRefusedTail(t *testing.T) {
	tests := map[string]struct {
		status      int
		body        string
		wantSummary string
	}{
		"query rejected by Loki": {
			status:      http.StatusBadRequest,
			body:        "parse error at line 1",
			wantSummary: gcxerrors.SummaryInvalidQuery,
		},
		"server error": {
			status:      http.StatusBadGateway,
			body:        "bad gateway",
			wantSummary: gcxerrors.SummaryAPIError,
		},
		"no websocket upgrade": {
			status:      http.StatusNotFound,
			body:        "not found",
			wantSummary: gcxerrors.SummaryEndpointNotAvailable,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			loader := newTailGrafana(t, func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, tc.body, tc.status)
			})

			stdout, err := executeTail(t, loader, 1, "-d", "loki-uid", `{app="checkout"} |=`)

			var detailed gcxerrors.DetailedError
			require.ErrorAs(t, err, &detailed)
			assert.Equal(t, tc.wantSummary, detailed.Summary)
			assert.Contains(t, detailed.Details, tc.body)
			assert.Empty(t, stdout)
		})
	}
}

func TestTailCmd_ReportsAuthRefusalAsHTTPStatus(t *testing.T) {
	loader := newTailGrafana(t, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "invalid API key", http.StatusUnauthorized)
	})

	_, err := executeTail(t, loader, 1, "-d", "loki-uid", `{app="checkout"}`)

	var statusErr *gcxerrors.HTTPStatusError
	require.ErrorAs(t, err, &statusErr)
	assert.Equal(t, http.StatusUnauthorized, statusErr.Status)
	assert.Equal(t, "invalid API key", statusErr.ServerMessage)
}

func TestTailCmd_RejectsMetricQueryBeforeConnecting(t *testing.T) {
	_, err := executeTail(t, &providers.ConfigLoader{}, 1, `rate({app="checkout"}[5m])`)

	var detailed gcxerrors.DetailedError
	require.ErrorAs(t, err, &detailed)
	assert.Equal(t, gcxerrors.SummaryInvalidQuery, detailed.Summary)
	assert.Contains(t, detailed.Suggestions, "Run metric LogQL with gcx logs metrics")
	require.NotNil(t, detailed.ExitCode)
	assert.Equal(t, gcxerrors.ExitUsageError, *detailed.ExitCode)
}

func TestTailCmd_ValidatesFlags(t *testing.T) {
	tests := map[string]struct {
		args    []string
		wantErr string
	}{
		"unknown output format": {
			args:    []string{"-o", "table", `{app="checkout"}`},
			wantErr: "unknown output format 'table'. Valid formats are: agents, json, raw, text",
		},
		"negative since": {
			args:    []string{"--since", "-5m", `{app="checkout"}`},
			wantErr: "--since must be greater than 0",
		},
		"negative limit": {
			args:    []string{"--limit", "-1", `{app="checkout"}`},
			wantErr: "--limit must be >= 0, got -1",
		},
		"missing expression": {
			args:    nil,
			wantErr: "expression is required",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := executeTail(t, &providers.ConfigLoader{}, 1, tc.args...)

			usageErr, ok := errors.AsType[*gcxerrors.UsageError](err)
			require.True(t, ok, "want a usage error, got %T: %v", err, err)
			assert.Contains(t, usageErr.Error(), tc.wantErr)
			assert.Equal(t, "test tail [EXPR] [flags]", usageErr.Expected)
		})
	}
}
