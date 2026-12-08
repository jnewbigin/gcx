package loki

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/grafana/gcx/internal/httputils"
	"github.com/grafana/grafana-app-sdk/logging"
	"k8s.io/client-go/rest"
)

const (
	tailHandshakeTimeout = 30 * time.Second
	// tailIdleTimeout bounds how long a connection may go without any frame,
	// pings included, before it is treated as lost. Loki pings tail clients
	// every second, so only a dead connection stays silent this long.
	tailIdleTimeout = 60 * time.Second
	// tailMaxReconnects is the number of consecutive reconnect attempts made
	// before a lost tail is reported as failed.
	tailMaxReconnects = 5
	tailMaxBackoff    = 30 * time.Second
	// tailStableAfter is how long a connection must stay open, without
	// delivering anything, for it to reset the reconnect budget. A server that
	// accepts the upgrade and closes straight away therefore cannot cause an
	// endless reconnect loop.
	tailStableAfter        = 30 * time.Second
	tailRefusalBodyLimit   = 4 << 10
	tailCloseWriteDeadline = time.Second
)

// TailRequest describes a live tail of a log LogQL expression.
type TailRequest struct {
	Query string
	// Start is where Loki begins replaying matching entries before it switches
	// to live delivery. Zero means the moment the connection opens, so only new
	// entries are delivered.
	Start time.Time
	// Limit caps the number of entries Loki replays from Start, and from the
	// resume point after a reconnect. Zero leaves Loki's default in place.
	Limit int
}

// TailHandler receives what an open tail delivers. A nil callback is skipped.
type TailHandler struct {
	// Entries receives each stream's new entries in the order Loki sent them,
	// with entries already delivered before a reconnect removed. A non-nil
	// error stops the tail and is returned by Run.
	Entries func(StreamEntry) error
	// Dropped receives the number of entries Loki discarded because the
	// client did not keep up.
	Dropped func(count int)
	// Reconnecting is called before each reconnect attempt.
	Reconnecting func(TailReconnect)
	// Resuming is called after each reconnect delay and before the dial, with
	// the start the reconnect replays from. A non-nil error stops the tail
	// without dialling and is returned by Run.
	Resuming func(ctx context.Context, start time.Time) error
}

// TailReconnect describes one reconnect attempt after a tail connection was
// lost.
type TailReconnect struct {
	Attempt     int
	MaxAttempts int
	Delay       time.Duration
	Cause       error
}

// TailRefusedError reports that Grafana answered a tail request without
// switching to the WebSocket protocol. Body holds the start of the response
// body, which usually carries Grafana's or Loki's reason.
type TailRefusedError struct {
	StatusCode int
	Body       string
}

func (e *TailRefusedError) Error() string {
	msg := fmt.Sprintf("the server refused the Loki tail connection with HTTP %d", e.StatusCode)
	if e.Body != "" {
		msg += ": " + e.Body
	}
	return msg
}

// TailCredentialError reports that the credentials for a tail connection
// could not be produced, for example because an OAuth token could not be
// refreshed. Retrying the connection cannot fix it.
type TailCredentialError struct {
	Err error
}

func (e *TailCredentialError) Error() string { return e.Err.Error() }

func (e *TailCredentialError) Unwrap() error { return e.Err }

// TailLostError reports that a tail connection was lost and every reconnect
// attempt failed. Err is the last connection failure.
type TailLostError struct {
	Attempts int
	Err      error
}

func (e *TailLostError) Error() string {
	return fmt.Sprintf("lost the Loki tail connection and could not reconnect after %d attempts: %v", e.Attempts, e.Err)
}

func (e *TailLostError) Unwrap() error { return e.Err }

// Tail is an open live tail of a Loki datasource. It is not safe for
// concurrent use.
type Tail struct {
	client        *Client
	datasourceUID string
	req           TailRequest
	conn          *websocket.Conn
	cursor        tailCursor
	backoff       func(attempt int) time.Duration
}

// OpenTail connects to the tail endpoint of the Loki datasource through
// Grafana's datasource proxy and returns the open tail. It returns a
// *TailRefusedError when the server answers without upgrading to a WebSocket,
// and the dial error when the server cannot be reached. Nothing is retried.
func (c *Client) OpenTail(ctx context.Context, datasourceUID string, req TailRequest) (*Tail, error) {
	if req.Start.IsZero() {
		req.Start = time.Now()
	}
	t := &Tail{
		client:        c,
		datasourceUID: datasourceUID,
		req:           req,
		backoff:       tailBackoff,
	}
	conn, err := t.dial(ctx, req.Start)
	if err != nil {
		return nil, err
	}
	t.conn = conn
	return t, nil
}

// Run delivers entries to h until ctx is cancelled, a callback returns an
// error, or a lost connection cannot be re-established. A lost connection is
// re-opened with bounded exponential backoff, resuming from the newest
// entry already delivered. Run returns ctx.Err() after cancellation, the
// error of a callback, a *TailRefusedError when a reconnect is refused with a
// non-5xx status, a *TailCredentialError when the credentials cannot be
// produced, or a *TailLostError once the reconnect attempts run out. The
// connection is closed when Run returns.
func (t *Tail) Run(ctx context.Context, h TailHandler) error {
	attempt := 0
	for {
		opened := time.Now()
		delivered, err := t.read(ctx, h)
		if hErr, ok := errors.AsType[handlerError](err); ok {
			return hErr.err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if delivered || time.Since(opened) >= tailStableAfter {
			attempt = 0
		}
		t.cursor.resume()

		for {
			attempt++
			if attempt > tailMaxReconnects {
				return &TailLostError{Attempts: tailMaxReconnects, Err: err}
			}
			delay := t.backoff(attempt)
			if h.Reconnecting != nil {
				h.Reconnecting(TailReconnect{Attempt: attempt, MaxAttempts: tailMaxReconnects, Delay: delay, Cause: err})
			}
			if sleepErr := sleepContext(ctx, delay); sleepErr != nil {
				return sleepErr
			}
			start := t.resumeStart()
			if h.Resuming != nil {
				if resumeErr := h.Resuming(ctx, start); resumeErr != nil {
					return resumeErr
				}
			}
			conn, dialErr := t.dial(ctx, start)
			if dialErr == nil {
				t.conn = conn
				break
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if _, ok := errors.AsType[*TailCredentialError](dialErr); ok {
				return dialErr
			}
			if refused, ok := errors.AsType[*TailRefusedError](dialErr); ok && refused.StatusCode < http.StatusInternalServerError {
				return dialErr
			}
			err = dialErr
		}
	}
}

// Close closes the tail's current connection. It is safe to call after Run
// has returned.
func (t *Tail) Close() error {
	if t.conn == nil {
		return nil
	}
	return t.conn.Close()
}

// handlerError marks an error returned by a TailHandler callback, so Run can
// tell it apart from a connection failure.
type handlerError struct {
	err error
}

func (e handlerError) Error() string { return e.err.Error() }

func (e handlerError) Unwrap() error { return e.err }

// read consumes frames from the current connection until it fails or ctx is
// cancelled, then closes it. It reports whether any data frame arrived, and
// returns a handlerError when a callback failed.
func (t *Tail) read(ctx context.Context, h TailHandler) (bool, error) {
	conn := t.conn
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() {
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
			time.Now().Add(tailCloseWriteDeadline))
		_ = conn.Close()
	})
	defer stop()

	extendDeadline := func() { _ = conn.SetReadDeadline(time.Now().Add(tailIdleTimeout)) }
	extendDeadline()
	defaultPing := conn.PingHandler()
	conn.SetPingHandler(func(data string) error {
		extendDeadline()
		return defaultPing(data)
	})

	delivered := false
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return delivered, err
		}
		extendDeadline()
		delivered = true
		if err := t.deliver(data, h); err != nil {
			return delivered, err
		}
	}
}

// tailFrame is one message from Loki's tail endpoint.
type tailFrame struct {
	Streams        []tailStream      `json:"streams"`
	DroppedEntries []json.RawMessage `json:"dropped_entries"`
}

type tailStream struct {
	Stream map[string]string   `json:"stream"`
	Values [][]json.RawMessage `json:"values"`
}

// deliver decodes one frame and passes its new entries to h.
func (t *Tail) deliver(data []byte, h TailHandler) error {
	var frame tailFrame
	if err := json.Unmarshal(data, &frame); err != nil {
		return fmt.Errorf("decoding Loki tail frame: %w", err)
	}
	if len(frame.DroppedEntries) > 0 && h.Dropped != nil {
		h.Dropped(len(frame.DroppedEntries))
	}
	for _, s := range frame.Streams {
		stream := StreamEntry{Stream: s.Stream}
		streamKey := labelsKey(s.Stream)
		for _, raw := range s.Values {
			entry, nanos, err := decodeTailValue(raw)
			if err != nil {
				return err
			}
			if t.cursor.admit(nanos, streamKey, entry) {
				stream.Values = append(stream.Values, entry)
			}
		}
		if len(stream.Values) == 0 || h.Entries == nil {
			continue
		}
		if err := h.Entries(stream); err != nil {
			return handlerError{err: err}
		}
	}
	return nil
}

// decodeTailValue decodes one ["<ns timestamp>", "<line>", {metadata}] entry.
// The optional metadata element is either a flat structured-metadata map or,
// with categorised labels, an object holding structuredMetadata and parsed.
func decodeTailValue(raw []json.RawMessage) (LogEntry, int64, error) {
	if len(raw) < 2 {
		return LogEntry{}, 0, fmt.Errorf("decoding Loki tail entry: want at least 2 elements, got %d", len(raw))
	}
	var entry LogEntry
	if err := json.Unmarshal(raw[0], &entry.Timestamp); err != nil {
		return LogEntry{}, 0, fmt.Errorf("decoding Loki tail timestamp: %w", err)
	}
	nanos, err := strconv.ParseInt(entry.Timestamp, 10, 64)
	if err != nil {
		return LogEntry{}, 0, fmt.Errorf("decoding Loki tail timestamp: %w", err)
	}
	if err := json.Unmarshal(raw[1], &entry.Line); err != nil {
		return LogEntry{}, 0, fmt.Errorf("decoding Loki tail line: %w", err)
	}
	if len(raw) > 2 {
		var flat map[string]string
		if json.Unmarshal(raw[2], &flat) == nil {
			entry.StructuredMetadata = nilIfEmpty(flat)
		} else {
			var categorized struct {
				StructuredMetadata map[string]string `json:"structuredMetadata"`
				Parsed             map[string]string `json:"parsed"`
			}
			if json.Unmarshal(raw[2], &categorized) == nil {
				entry.StructuredMetadata = nilIfEmpty(categorized.StructuredMetadata)
				entry.Parsed = nilIfEmpty(categorized.Parsed)
			}
		}
	}
	return entry, nanos, nil
}

// tailCursor remembers the newest timestamp delivered and the entries
// delivered at exactly that timestamp. A reconnect resumes from that
// timestamp, so Loki replays those entries once more; after resume, admit
// drops each of them once. Entries on one connection are never dropped,
// so identical entries Loki sends live are all delivered.
type tailCursor struct {
	started  bool
	newest   int64
	boundary []tailDelivered
	// replayed counts, by tailEntryKey, the boundary entries the current
	// connection is expected to send again.
	replayed map[string]int
}

// tailDelivered is one entry delivered at the cursor's newest timestamp.
type tailDelivered struct {
	streamKey string
	entry     LogEntry
}

// admit reports whether the entry with timestamp nanos on the stream with
// labels key streamKey should be delivered, and records it when it should.
// It returns false only for an entry that matches, by stream, line and
// metadata, a boundary entry not yet seen again since the last resume.
// Entries older than the newest timestamp are always admitted.
func (c *tailCursor) admit(nanos int64, streamKey string, entry LogEntry) bool {
	if nanos == c.newest && len(c.replayed) > 0 {
		key := tailEntryKey(streamKey, entry)
		if n := c.replayed[key]; n > 0 {
			if n == 1 {
				delete(c.replayed, key)
			} else {
				c.replayed[key] = n - 1
			}
			return false
		}
	}
	switch {
	case !c.started || nanos > c.newest:
		c.started = true
		c.newest = nanos
		c.boundary = append(c.boundary[:0], tailDelivered{streamKey: streamKey, entry: entry})
		if len(c.replayed) > 0 {
			clear(c.replayed)
		}
	case nanos == c.newest:
		c.boundary = append(c.boundary, tailDelivered{streamKey: streamKey, entry: entry})
	}
	return true
}

// resume marks every boundary entry as expected once more, replacing any
// expectations left from an earlier resume.
func (c *tailCursor) resume() {
	if len(c.boundary) == 0 {
		return
	}
	if c.replayed == nil {
		c.replayed = make(map[string]int, len(c.boundary))
	} else {
		clear(c.replayed)
	}
	for _, d := range c.boundary {
		c.replayed[tailEntryKey(d.streamKey, d.entry)]++
	}
}

// tailEntryKey identifies an entry within one timestamp by its stream
// labels, line, structured metadata and parsed labels, as Loki's own entry
// deduplication does.
func tailEntryKey(streamKey string, entry LogEntry) string {
	return streamKey + "\x00" + entry.Line + "\x00" + labelsKey(entry.StructuredMetadata) + "\x00" + labelsKey(entry.Parsed)
}

// resumeStart returns the start time for a reconnect: the newest delivered
// timestamp, or the original start when nothing has been delivered yet.
func (t *Tail) resumeStart() time.Time {
	if !t.cursor.started {
		return t.req.Start
	}
	return time.Unix(0, t.cursor.newest)
}

// dial opens one WebSocket connection to the tail endpoint, replaying from
// start.
func (t *Tail) dial(ctx context.Context, start time.Time) (*websocket.Conn, error) {
	target, err := t.client.tailURL(t.datasourceUID, t.req, start)
	if err != nil {
		return nil, err
	}
	header, err := t.client.restConfig.AuthHeader(ctx)
	if err != nil {
		return nil, &TailCredentialError{Err: err}
	}
	header.Set(httputils.CallerIDHeader, httputils.CallerIDValue)
	header.Set(queryTagsHeader, "Source=gcx")
	if ua := t.client.restConfig.UserAgent; ua != "" {
		header.Set("User-Agent", ua)
	}

	tlsConfig, err := rest.TLSConfigFor(&t.client.restConfig.Config)
	if err != nil {
		return nil, fmt.Errorf("building TLS config for Loki tail: %w", err)
	}
	proxy := t.client.restConfig.Proxy
	if proxy == nil {
		proxy = http.ProxyFromEnvironment
	}
	dialer := websocket.Dialer{
		NetDialContext:   t.client.restConfig.Dial,
		Proxy:            proxy,
		TLSClientConfig:  tlsConfig,
		HandshakeTimeout: tailHandshakeTimeout,
	}

	logger := logging.FromContext(ctx)
	logger.Debug("Opening Loki tail", "datasource", t.datasourceUID, "start", start)
	conn, resp, err := dialer.DialContext(ctx, target, header)
	if err != nil {
		if resp != nil {
			defer resp.Body.Close()
			body, _ := io.ReadAll(io.LimitReader(resp.Body, tailRefusalBodyLimit))
			logger.Debug("Loki tail refused", "status", resp.StatusCode)
			return nil, &TailRefusedError{StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(body))}
		}
		return nil, fmt.Errorf("connecting to the Loki tail endpoint: %w", err)
	}
	logger.Debug("Loki tail open", "status", resp.StatusCode)
	return conn, nil
}

// tailURL returns the WebSocket URL of the datasource's tail endpoint. The
// path is appended to the configured host's own path, which is a proxy prefix
// in OAuth mode.
func (c *Client) tailURL(datasourceUID string, req TailRequest, start time.Time) (string, error) {
	u, err := url.Parse(c.restConfig.Host)
	if err != nil {
		return "", fmt.Errorf("parsing Grafana URL: %w", err)
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	default:
		return "", fmt.Errorf("unsupported Grafana URL scheme %q for Loki tail", u.Scheme)
	}
	u = u.JoinPath("api", "datasources", "proxy", "uid", datasourceUID, "loki", "api", "v1", "tail")

	q := url.Values{}
	q.Set("query", req.Query)
	q.Set("start", strconv.FormatInt(start.UnixNano(), 10))
	if req.Limit > 0 {
		q.Set("limit", strconv.Itoa(req.Limit))
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// tailBackoff returns the delay before reconnect attempt n (1-based):
// 1s, 2s, 4s, ... capped at tailMaxBackoff.
func tailBackoff(attempt int) time.Duration {
	d := time.Second << (attempt - 1)
	if d <= 0 || d > tailMaxBackoff {
		return tailMaxBackoff
	}
	return d
}

// sleepContext waits for d, returning ctx.Err() if ctx is cancelled first.
func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
