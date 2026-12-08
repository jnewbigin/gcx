package loki

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/grafana/gcx/internal/gcxerrors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTailEmitter_Finish(t *testing.T) {
	errLost := errors.New("lost the Loki tail connection and could not reconnect after 5 attempts: EOF")
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	tests := map[string]struct {
		format      string
		ctx         context.Context //nolint:containedctx // each case runs finish under its own context
		runErr      error
		wantStdout  string
		wantErr     error
		wantEmitted bool
	}{
		"interrupted json tail succeeds with ok stream_end": {
			format:     tailFormatJSON,
			ctx:        cancelled,
			runErr:     context.Canceled,
			wantStdout: `{"type":"gcx.stream_end","schema_version":"1","ok":true}` + "\n",
		},
		"interrupted text tail succeeds silently": {
			format: tailFormatText,
			ctx:    cancelled,
			runErr: context.Canceled,
		},
		"failed json tail ends with an error stream_end": {
			format:      tailFormatJSON,
			ctx:         context.Background(),
			runErr:      errLost,
			wantStdout:  `{"type":"gcx.stream_end","schema_version":"1","ok":false,"error":{"summary":"lost the Loki tail connection and could not reconnect after 5 attempts: EOF","exitCode":1}}` + "\n",
			wantErr:     errLost,
			wantEmitted: true,
		},
		"failed text tail returns the error for ordinary reporting": {
			format:  tailFormatText,
			ctx:     context.Background(),
			runErr:  errLost,
			wantErr: errLost,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			e := newTailEmitter(&stdout, &stderr, tc.format)

			err := e.finish(tc.ctx, tc.runErr)

			assert.Equal(t, tc.wantStdout, stdout.String())
			if tc.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
			var emitted *gcxerrors.EmittedError
			assert.Equal(t, tc.wantEmitted, errors.As(err, &emitted))
		})
	}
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
