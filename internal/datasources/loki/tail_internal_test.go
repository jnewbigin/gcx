package loki

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/grafana/gcx/internal/gcxerrors"
	"github.com/grafana/gcx/internal/query/loki"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTailEmitter_Finish_ShouldReportTheOutcome(t *testing.T) {
	errLost := &loki.TailLostError{Attempts: 5, Err: errors.New("EOF")}
	errRefused := &loki.TailRefusedError{StatusCode: http.StatusForbidden, Body: "access denied"}
	errCredentials := &loki.TailCredentialError{Err: errors.New("token refresh failed: refresh token expired")}
	errBlocked := gcxerrors.DetailedError{Summary: gcxerrors.SummaryQueryBlocked, Details: "estimated scan 2.0 TiB"}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := map[string]struct {
		format string
		ctx    context.Context //nolint:containedctx // each case runs finish under its own context
		runErr error
		// wantStdout is the exact terminal line, or empty for none.
		wantStdout string
		// wantExit is the exit code an EmittedError carries, or 0 when the
		// error is returned for ordinary reporting.
		wantExit int
		wantErr  error
	}{
		"interrupted json tail ends with a cancelled stream_end": {
			format:     tailFormatJSON,
			ctx:        cancelled,
			runErr:     context.Canceled,
			wantStdout: `{"type":"gcx.stream_end","schema_version":"1","ok":false,"error":{"summary":"Operation cancelled","details":"the tail was interrupted","exitCode":5}}`,
			wantExit:   gcxerrors.ExitCancelled,
			wantErr:    context.Canceled,
		},
		"interrupted text tail returns the cancellation": {
			format:  tailFormatText,
			ctx:     cancelled,
			runErr:  context.Canceled,
			wantErr: context.Canceled,
		},
		"lost json tail ends with a network error": {
			format:     tailFormatJSON,
			ctx:        context.Background(),
			runErr:     errLost,
			wantStdout: `{"type":"gcx.stream_end","schema_version":"1","ok":false,"error":{"summary":"Network error","details":"lost the Loki tail connection and could not reconnect after 5 attempts: EOF","exitCode":1}}`,
			wantExit:   gcxerrors.ExitGeneralError,
			wantErr:    errLost,
		},
		"forbidden reconnect ends json with an authorisation failure": {
			format:     tailFormatJSON,
			ctx:        context.Background(),
			runErr:     errRefused,
			wantStdout: `{"type":"gcx.stream_end","schema_version":"1","ok":false,"error":{"summary":"Authorization failed","details":"the server refused the Loki tail connection with HTTP 403: access denied","exitCode":3}}`,
			wantExit:   gcxerrors.ExitAuthFailure,
			wantErr:    errRefused,
		},
		"credential failure ends json with an authentication failure": {
			format:     tailFormatJSON,
			ctx:        context.Background(),
			runErr:     errCredentials,
			wantStdout: `{"type":"gcx.stream_end","schema_version":"1","ok":false,"error":{"summary":"Authentication failed","details":"Could not produce credentials for the Loki tail: token refresh failed: refresh token expired","exitCode":3}}`,
			wantExit:   gcxerrors.ExitAuthFailure,
			wantErr:    errCredentials,
		},
		"blocked resume ends json with the guardrail refusal": {
			format:     tailFormatJSON,
			ctx:        context.Background(),
			runErr:     errBlocked,
			wantStdout: `{"type":"gcx.stream_end","schema_version":"1","ok":false,"error":{"summary":"Query blocked","details":"estimated scan 2.0 TiB","exitCode":1}}`,
			wantExit:   gcxerrors.ExitGeneralError,
		},
		"failed text tail returns the error for ordinary reporting": {
			format:  tailFormatText,
			ctx:     context.Background(),
			runErr:  errLost,
			wantErr: errLost,
		},
		"forbidden text reconnect returns an HTTP status error": {
			format:  tailFormatText,
			ctx:     context.Background(),
			runErr:  errRefused,
			wantErr: errRefused,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			e := newTailEmitter(&stdout, &stderr, tc.format)

			err := e.finish(tc.ctx, tc.runErr)

			assert.Equal(t, tc.wantStdout, strings.TrimSuffix(stdout.String(), "\n"))
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}
			emitted, isEmitted := errors.AsType[*gcxerrors.EmittedError](err)
			if tc.wantExit == 0 {
				assert.False(t, isEmitted, "error %v must be reported, not emitted", err)
				return
			}
			require.True(t, isEmitted, "error %v must be emitted", err)
			assert.Equal(t, tc.wantExit, emitted.Code)
		})
	}
}

func TestTailEmitter_Finish_ShouldSucceedWhenTheTailEnds(t *testing.T) {
	var stdout bytes.Buffer
	e := newTailEmitter(&stdout, &bytes.Buffer{}, tailFormatJSON)

	require.NoError(t, e.finish(context.Background(), nil))
	// Exact lines, not JSONEq: the envelope fields must come first.
	assert.Equal(t, []string{`{"type":"gcx.stream_end","schema_version":"1","ok":true}`}, strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n"))
}

func TestTailEmitter_Dropped(t *testing.T) {
	t.Run("text warns at most once per interval and reports the rest on finish", func(t *testing.T) {
		var stderr bytes.Buffer
		e := newTailEmitter(&bytes.Buffer{}, &stderr, tailFormatText)
		clock := time.Unix(1_700_000_000, 0)
		e.now = func() time.Time { return clock }

		e.dropped(1000)
		clock = clock.Add(time.Second)
		e.dropped(1000)
		e.dropped(189)
		clock = clock.Add(tailDroppedInterval)
		e.dropped(5)
		e.dropped(7)
		require.NoError(t, e.finish(context.Background(), nil))

		got := strings.Split(strings.TrimSpace(stderr.String()), "\n")
		require.Len(t, got, 3, "stderr:\n%s", stderr.String())
		assert.Contains(t, got[0], "dropped 1000 log lines")
		assert.Contains(t, got[1], "dropped 1194 log lines")
		assert.Contains(t, got[2], "dropped 7 log lines")
	})

	t.Run("json emits one event per report", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		e := newTailEmitter(&stdout, &stderr, tailFormatJSON)

		e.dropped(3)
		e.dropped(4)

		// Exact lines, not JSONEq: the envelope fields must come first.
		assert.Equal(t, []string{
			`{"type":"gcx.stream_event","schema_version":"1","event":"dropped","count":3}`,
			`{"type":"gcx.stream_event","schema_version":"1","event":"dropped","count":4}`,
		}, strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n"))
		assert.Empty(t, stderr.String())
	})
}

func TestTailEmitter_Finish_ReturnsStdoutWriteError(t *testing.T) {
	errClosed := errors.New("broken pipe")
	e := newTailEmitter(&bytes.Buffer{}, &bytes.Buffer{}, tailFormatJSON)
	e.writeErr = errClosed

	err := e.finish(context.Background(), errClosed)

	require.ErrorIs(t, err, errClosed)
	var emitted *gcxerrors.EmittedError
	assert.NotErrorAs(t, err, &emitted, "a broken stdout cannot carry an emitted result")
}
