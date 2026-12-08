package loki_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/grafana/gcx/internal/config"
	"github.com/grafana/gcx/internal/httputils"
	"github.com/grafana/gcx/internal/query/loki"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
)

// tailServer is a fake Grafana datasource proxy serving Loki's tail endpoint.
// serve is called for every connection with its 0-based index; it either
// refuses the request or upgrades it and writes frames.
type tailServer struct {
	*httptest.Server

	mu       sync.Mutex
	requests []*http.Request
}

func newTailServer(t *testing.T, serve func(n int, w http.ResponseWriter, r *http.Request)) *tailServer {
	t.Helper()
	s := &tailServer{}
	var conns atomic.Int32
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.requests = append(s.requests, r.Clone(r.Context()))
		s.mu.Unlock()
		serve(int(conns.Add(1)-1), w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

// request returns the n-th request the server received.
func (s *tailServer) request(t *testing.T, n int) *http.Request {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Greater(t, len(s.requests), n, "server received %d requests", len(s.requests))
	return s.requests[n]
}

// upgradeAndSend upgrades the request, writes frames, then either closes the
// connection abruptly or waits for the client to go away.
func upgradeAndSend(t *testing.T, w http.ResponseWriter, r *http.Request, hangUp bool, frames ...string) {
	t.Helper()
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
	if hangUp {
		return
	}
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

func newTailClient(t *testing.T, host string) *loki.Client {
	t.Helper()
	client, err := loki.NewClient(config.NamespacedRESTConfig{
		Config:    rest.Config{Host: host, BearerToken: "test-token"},
		Namespace: "default",
	})
	require.NoError(t, err)
	return client
}

func openTail(t *testing.T, client *loki.Client, req loki.TailRequest) *loki.Tail {
	t.Helper()
	tail, err := client.OpenTail(t.Context(), "loki-uid", req)
	require.NoError(t, err)
	tail.SetBackoff(func(int) time.Duration { return time.Millisecond })
	t.Cleanup(func() { _ = tail.Close() })
	return tail
}

// collector records what a tail delivers and cancels the run once want
// lines have arrived.
type collector struct {
	mu         sync.Mutex
	lines      []string
	dropped    int
	reconnects []loki.TailReconnect
	want       int
	cancel     context.CancelFunc
}

func (c *collector) handler() loki.TailHandler {
	return loki.TailHandler{
		Entries: func(s loki.StreamEntry) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			for _, e := range s.Values {
				line := s.Stream["app"] + ":" + e.Line
				if id := e.StructuredMetadata["trace_id"]; id != "" {
					line += "#" + id
				}
				c.lines = append(c.lines, line)
			}
			if c.want > 0 && len(c.lines) >= c.want {
				c.cancel()
			}
			return nil
		},
		Dropped: func(n int) {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.dropped += n
		},
		Reconnecting: func(r loki.TailReconnect) {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.reconnects = append(c.reconnects, r)
		},
	}
}

func TestClient_OpenTail_SendsTailRequest(t *testing.T) {
	srv := newTailServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		upgradeAndSend(t, w, r, false)
	})
	client := newTailClient(t, srv.URL+"/assistant/api/cli/v1/proxy")
	start := time.Unix(0, 1_700_000_000_123_456_789)

	tail := openTail(t, client, loki.TailRequest{Query: `{app="checkout"}`, Start: start, Limit: 25})
	require.NoError(t, tail.Close())

	req := srv.request(t, 0)
	assert.Equal(t, "/assistant/api/cli/v1/proxy/api/datasources/proxy/uid/loki-uid/loki/api/v1/tail", req.URL.Path)
	assert.Equal(t, url.Values{
		"query": {`{app="checkout"}`},
		"start": {"1700000000123456789"},
		"limit": {"25"},
	}, req.URL.Query())
	assert.Equal(t, "Bearer test-token", req.Header.Get("Authorization"))
	assert.Equal(t, httputils.CallerIDValue, req.Header.Get(httputils.CallerIDHeader))
	assert.Equal(t, "Source=gcx", req.Header.Get("X-Query-Tags"))
}

func TestClient_OpenTail_ZeroStartMeansNow(t *testing.T) {
	srv := newTailServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		upgradeAndSend(t, w, r, false)
	})
	before := time.Now()

	tail := openTail(t, newTailClient(t, srv.URL), loki.TailRequest{Query: `{app="checkout"}`})
	require.NoError(t, tail.Close())

	start, err := loki.ParseTimestamp(srv.request(t, 0).URL.Query().Get("start"))
	require.NoError(t, err)
	assert.False(t, start.Before(before), "start %v is before the call at %v", start, before)
	assert.Empty(t, srv.request(t, 0).URL.Query().Get("limit"))
}

func TestClient_OpenTail_ReturnsRefusal(t *testing.T) {
	srv := newTailServer(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "parse error: queries require at least one regexp or equality matcher", http.StatusBadRequest)
	})

	_, err := newTailClient(t, srv.URL).OpenTail(t.Context(), "loki-uid", loki.TailRequest{Query: `{}`})

	var refused *loki.TailRefusedError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, http.StatusBadRequest, refused.StatusCode)
	assert.Equal(t, "parse error: queries require at least one regexp or equality matcher", refused.Body)
}

func TestTail_Run_DeliversEntries(t *testing.T) {
	srv := newTailServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		upgradeAndSend(t, w, r, false,
			`{"streams":[{"stream":{"app":"a"},"values":[["100","one"],["101","two",{"trace_id":"abc"}]]},`+
				`{"stream":{"app":"b"},"values":[["100","three"]]}],"dropped_entries":[{"timestamp":"99"},{"timestamp":"98"}]}`)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := &collector{want: 3, cancel: cancel}

	err := openTail(t, newTailClient(t, srv.URL), loki.TailRequest{Query: `{app=~"a|b"}`}).Run(ctx, c.handler())

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []string{"a:one", "a:two#abc", "b:three"}, c.lines)
	assert.Equal(t, 2, c.dropped)
	assert.Empty(t, c.reconnects)
}

func TestTail_Run_ShouldDeliverEachEntryOnce(t *testing.T) {
	tests := map[string]struct {
		// connections holds the frame each connection sends. Every connection
		// but the last hangs up after its frame.
		connections []string
		want        []string
	}{
		"replayed boundary entries are dropped after a resume": {
			connections: []string{
				`{"streams":[{"stream":{"app":"a"},"values":[["100","one"],["200","two"],["200","three"]]}]}`,
				`{"streams":[{"stream":{"app":"a"},"values":[["200","two"],["200","three"],["200","four"],["300","five"]]}]}`,
			},
			want: []string{"a:one", "a:two", "a:three", "a:four", "a:five"},
		},
		"identical live entries are all delivered": {
			connections: []string{
				`{"streams":[{"stream":{"app":"a"},"values":[["200","retry"],["200","retry"],["300","done"]]}]}`,
			},
			want: []string{"a:retry", "a:retry", "a:done"},
		},
		"live entries that differ only in metadata are all delivered": {
			connections: []string{
				`{"streams":[{"stream":{"app":"a"},"values":[["200","GET /",{"trace_id":"t1"}],["200","GET /",{"trace_id":"t2"}]]}]}`,
			},
			want: []string{"a:GET /#t1", "a:GET /#t2"},
		},
		"a replayed entry with new metadata is not a repeat": {
			connections: []string{
				`{"streams":[{"stream":{"app":"a"},"values":[["200","GET /",{"trace_id":"t1"}]]}]}`,
				`{"streams":[{"stream":{"app":"a"},"values":[["200","GET /",{"trace_id":"t1"}],["200","GET /",{"trace_id":"t2"}]]}]}`,
			},
			want: []string{"a:GET /#t1", "a:GET /#t2"},
		},
		"a repeated entry is dropped only as often as it was delivered": {
			connections: []string{
				`{"streams":[{"stream":{"app":"a"},"values":[["200","retry"],["200","retry"]]}]}`,
				`{"streams":[{"stream":{"app":"a"},"values":[["200","retry"],["200","retry"],["200","retry"]]}]}`,
			},
			want: []string{"a:retry", "a:retry", "a:retry"},
		},
		"the same line on another stream is not a repeat": {
			connections: []string{
				`{"streams":[{"stream":{"app":"a"},"values":[["200","boot"]]}]}`,
				`{"streams":[{"stream":{"app":"a"},"values":[["200","boot"]]},{"stream":{"app":"b"},"values":[["200","boot"]]}]}`,
			},
			want: []string{"a:boot", "b:boot"},
		},
		"expectations survive a reconnect that delivers nothing": {
			connections: []string{
				`{"streams":[{"stream":{"app":"a"},"values":[["200","two"]]}]}`,
				`{"streams":[]}`,
				`{"streams":[{"stream":{"app":"a"},"values":[["200","two"],["300","three"]]}]}`,
			},
			want: []string{"a:two", "a:three"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			last := len(tc.connections) - 1
			srv := newTailServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
				upgradeAndSend(t, w, r, n < last, tc.connections[min(n, last)])
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := &collector{want: len(tc.want), cancel: cancel}

			err := openTail(t, newTailClient(t, srv.URL), loki.TailRequest{Query: `{app=~"a|b"}`}).Run(ctx, c.handler())

			require.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, tc.want, c.lines)
			assert.Len(t, c.reconnects, last)
		})
	}
}

func TestTail_Run_ShouldResumeFromNewestDeliveredEntry(t *testing.T) {
	srv := newTailServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		upgradeAndSend(t, w, r, n == 0, `{"streams":[{"stream":{"app":"a"},"values":[["100","one"],["200","two"]]}]}`)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var resumedFrom []time.Time
	h := loki.TailHandler{
		Resuming: func(_ context.Context, start time.Time) error {
			resumedFrom = append(resumedFrom, start)
			return nil
		},
		Entries: func(loki.StreamEntry) error {
			if len(resumedFrom) > 0 {
				cancel()
			}
			return nil
		},
	}

	err := openTail(t, newTailClient(t, srv.URL), loki.TailRequest{Query: `{app="a"}`, Limit: 10}).Run(ctx, h)

	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, resumedFrom, 1)
	assert.True(t, time.Unix(0, 200).Equal(resumedFrom[0]), "resumed from %v", resumedFrom[0])
	resumed := srv.request(t, 1).URL.Query()
	assert.Equal(t, "200", resumed.Get("start"))
	assert.Equal(t, "10", resumed.Get("limit"))
}

func TestTail_Run_ShouldStopWhenResumingRefuses(t *testing.T) {
	srv := newTailServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		upgradeAndSend(t, w, r, true)
	})
	errBlocked := errors.New("query blocked")
	start := time.Unix(0, 1_700_000_000_000_000_000)
	var resumedFrom time.Time

	err := openTail(t, newTailClient(t, srv.URL), loki.TailRequest{Query: `{app="a"}`, Start: start}).Run(t.Context(), loki.TailHandler{
		Resuming: func(_ context.Context, s time.Time) error {
			resumedFrom = s
			return errBlocked
		},
	})

	require.ErrorIs(t, err, errBlocked)
	assert.True(t, start.Equal(resumedFrom), "resumed from %v, want the original start %v", resumedFrom, start)
	srv.mu.Lock()
	defer srv.mu.Unlock()
	assert.Len(t, srv.requests, 1, "a refused resume must not dial")
}

func TestTail_Run_StopsReconnecting(t *testing.T) {
	tests := map[string]struct {
		refusal        int
		wantReconnects int
		wantErr        string
	}{
		"after the retry budget on server errors": {
			refusal:        http.StatusBadGateway,
			wantReconnects: 5,
			wantErr:        "could not reconnect after 5 attempts",
		},
		"at once when the reconnect is refused as unauthorised": {
			refusal:        http.StatusUnauthorized,
			wantReconnects: 1,
			wantErr:        "HTTP 401",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			srv := newTailServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
				if n == 0 {
					upgradeAndSend(t, w, r, true)
					return
				}
				w.WriteHeader(tc.refusal)
			})
			c := &collector{}

			err := openTail(t, newTailClient(t, srv.URL), loki.TailRequest{Query: `{app="a"}`}).Run(t.Context(), c.handler())

			require.ErrorContains(t, err, tc.wantErr)
			var refused *loki.TailRefusedError
			require.ErrorAs(t, err, &refused)
			assert.Equal(t, tc.refusal, refused.StatusCode)
			assert.Len(t, c.reconnects, tc.wantReconnects)
		})
	}
}

func TestTail_Run_ReturnsHandlerError(t *testing.T) {
	srv := newTailServer(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		upgradeAndSend(t, w, r, false, `{"streams":[{"stream":{"app":"a"},"values":[["100","one"]]}]}`)
	})
	errStop := errors.New("stdout closed")

	err := openTail(t, newTailClient(t, srv.URL), loki.TailRequest{Query: `{app="a"}`}).Run(t.Context(), loki.TailHandler{
		Entries: func(loki.StreamEntry) error { return errStop },
	})

	require.ErrorIs(t, err, errStop)
}
