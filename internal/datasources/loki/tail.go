package loki

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/grafana/gcx/internal/agent"
	dsquery "github.com/grafana/gcx/internal/datasources/query"
	"github.com/grafana/gcx/internal/gcxerrors"
	cmdio "github.com/grafana/gcx/internal/output"
	"github.com/grafana/gcx/internal/providers"
	"github.com/grafana/gcx/internal/query/loki"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

const (
	tailFormatText   = "text"
	tailFormatRaw    = "raw"
	tailFormatJSON   = "json"
	tailFormatAgents = "agents"

	// tailDefaultLimit matches Loki's own default replay limit for tails.
	tailDefaultLimit = 100
)

// tailFormats are the accepted -o values, in the order help lists them.
var tailFormats = []string{tailFormatAgents, tailFormatJSON, tailFormatRaw, tailFormatText} //nolint:gochecknoglobals // constant-like lookup table

type tailOpts struct {
	Datasource string
	Since      string
	Limit      int
	Force      bool
	Output     string

	expr  dsquery.SharedOpts
	since time.Duration
}

func (opts *tailOpts) setup(flags *pflag.FlagSet) {
	defaultFormat := tailFormatText
	if agent.IsAgentMode() {
		defaultFormat = tailFormatJSON
	}
	flags.StringVarP(&opts.Output, "output", "o", defaultFormat, "Output format. One of: "+strings.Join(tailFormats, ", "))
	_ = flags.SetAnnotation("output", cmdio.FormatFlagAnnotation, []string{"true"})

	flags.StringVarP(&opts.Datasource, "datasource", "d", "", "Datasource UID (required unless datasources.loki is configured)")
	opts.expr.SetupExprFlag(flags)
	flags.StringVar(&opts.Since, "since", "", "Replay matching lines from this far back before following (e.g., 5m, 1h); omit to show only new lines")
	flags.IntVar(&opts.Limit, "limit", tailDefaultLimit, "Maximum number of lines Loki replays from --since, and after a reconnect (0 leaves Loki's default)")
	flags.BoolVar(&opts.Force, "force", false, "Tail even if the Grafana Cloud cost guardrail would refuse the query")
}

func (opts *tailOpts) Validate() error {
	if !slices.Contains(tailFormats, opts.Output) {
		return fmt.Errorf("unknown output format '%s'. Valid formats are: %s", opts.Output, strings.Join(tailFormats, ", "))
	}
	if err := dsquery.ValidateLimit(opts.Limit); err != nil {
		return err
	}
	if opts.Since == "" {
		return nil
	}
	d, err := dsquery.ParseDuration(opts.Since)
	if err != nil {
		return fmt.Errorf("invalid --since duration: %w", err)
	}
	if d <= 0 {
		return errors.New("--since must be greater than 0")
	}
	opts.since = d
	return nil
}

// TailCmd returns the `tail` subcommand, which streams new log lines from a
// Loki datasource until interrupted.
func TailCmd(loader *providers.ConfigLoader) *cobra.Command {
	opts := &tailOpts{}

	cmd := &cobra.Command{
		Use:   "tail [EXPR]",
		Short: "Stream new log lines from a Loki datasource as they arrive",
		Long: `Stream new log lines matching a LogQL log query as they arrive, until interrupted.

EXPR is a LogQL log query; metric queries are not supported.
Datasource is resolved from -d flag or datasources.loki in your context.

Lines are pushed by Loki's tail endpoint over a WebSocket through Grafana's
datasource proxy, using the credentials of the current context. Only lines
that arrive after the command starts are shown, unless --since replays a
recent window first.

If the connection drops, gcx reconnects with backoff and resumes from the
newest line it printed, without repeating lines. Lines that Loki ingests late,
with a timestamp older than the resume point, can be missed, and a gap longer
than --limit lines is truncated to its newest --limit lines.

Default text output prints the timestamp, stream labels, and line. Use -o raw
for line bodies only. -o json, and agent mode, emit one gcx.stream_event JSON
object per line and end with a gcx.stream_end event.

On Grafana Cloud targets, the query cost guardrail refuses an over-broad
stream selector. It also checks the replayed window, with --since and before
every reconnect, and a refusal on reconnect ends the tail. Pass --force to
tail a query you know is wide.

An interrupt (Ctrl-C) ends the tail with exit code 5.`,
		Args: cobra.RangeArgs(0, 1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := opts.Validate(); err != nil {
				return gcxerrors.NewCommandUsageError(cmd, "", err)
			}
			expr, err := opts.expr.ResolveExpr(args, 0)
			if err != nil {
				return gcxerrors.NewCommandUsageError(cmd, "", err)
			}
			if !loki.IsLogQuery(expr) {
				return gcxerrors.DetailedError{
					Summary: gcxerrors.SummaryInvalidQuery,
					Details: "gcx logs tail follows log queries only, and this expression does not start with a {...} stream selector",
					Suggestions: []string{
						"Run metric LogQL with gcx logs metrics",
						`Tail the stream selector instead, e.g. gcx logs tail '{app="foo"}'`,
					},
					ExitCode: new(gcxerrors.ExitUsageError),
				}
			}

			ctx := cmd.Context()

			cfgCtx, cfg, err := dsquery.LoadContextAndConfig(ctx, loader)
			if err != nil {
				return err
			}

			datasourceUID, _, err := dsquery.ResolveValidateAndSaveDatasource(ctx, loader, opts.Datasource, cfgCtx, cfg, "loki")
			if err != nil {
				return err
			}

			client, err := loki.NewClient(cfg)
			if err != nil {
				return fmt.Errorf("failed to create client: %w", err)
			}

			stderr := cmd.ErrOrStderr()
			now := time.Now()
			start := now.Add(-opts.since)
			if err := guardTail(ctx, cfgCtx, cfg, client, stderr, opts.Force, datasourceUID, expr, opts.since > 0, start, now); err != nil {
				return err
			}

			tail, err := client.OpenTail(ctx, datasourceUID, loki.TailRequest{Query: expr, Start: start, Limit: opts.Limit})
			if err != nil {
				return tailOpenError(err)
			}
			defer tail.Close()

			emitter := newTailEmitter(cmd.OutOrStdout(), stderr, opts.Output)
			handler := emitter.handler()
			// A reconnect replays everything since the newest line printed, which
			// for a quiet filter over a busy stream can be hours of history.
			handler.Resuming = func(ctx context.Context, start time.Time) error {
				return guardTail(ctx, cfgCtx, cfg, client, stderr, opts.Force, datasourceUID, expr, true, start, time.Now())
			}
			return emitter.finish(ctx, tail.Run(ctx, handler))
		},
	}

	cmd.Annotations = map[string]string{
		agent.AnnotationTokenCost: "large",
		agent.AnnotationLLMHint:   `gcx logs tail -d abc123 '{job="grafana"} |= "error"' -o json`,
	}

	opts.setup(cmd.Flags())

	return cmd
}

// tailConnectionError reports whether err is a refusal or credential failure
// that tailOpenError explains.
func tailConnectionError(err error) bool {
	if _, ok := errors.AsType[*loki.TailRefusedError](err); ok {
		return true
	}
	_, ok := errors.AsType[*loki.TailCredentialError](err)
	return ok
}

// tailOpenError explains why a tail connection could not be opened. An
// authentication or authorisation refusal becomes an HTTP status error, so
// the shared converter reports it with the usual exit code and remediation,
// and credentials that cannot be produced are reported as an authentication
// failure.
func tailOpenError(err error) error {
	if credErr, ok := errors.AsType[*loki.TailCredentialError](err); ok {
		return gcxerrors.DetailedError{
			Summary:     gcxerrors.SummaryAuthenticationFailed,
			Details:     "Could not produce credentials for the Loki tail: " + credErr.Error(),
			Parent:      credErr,
			Suggestions: []string{"Re-authenticate if needed: gcx login"},
			ExitCode:    new(gcxerrors.ExitAuthFailure),
		}
	}
	refused, ok := errors.AsType[*loki.TailRefusedError](err)
	if !ok {
		return fmt.Errorf("failed to open the Loki tail: %w", err)
	}
	switch {
	case refused.StatusCode == http.StatusUnauthorized || refused.StatusCode == http.StatusForbidden:
		return &gcxerrors.HTTPStatusError{
			Status:        refused.StatusCode,
			Message:       refused.Error(),
			ServerMessage: refused.Body,
			Cause:         refused,
		}
	case refused.StatusCode == http.StatusBadRequest:
		return gcxerrors.DetailedError{
			Summary:     gcxerrors.SummaryInvalidQuery,
			Details:     "Loki rejected the tail query: " + refused.Body,
			Parent:      refused,
			Suggestions: []string{"Check the expression with gcx logs query EXPR --since 1m"},
		}
	case refused.StatusCode >= http.StatusInternalServerError:
		// Some queries Loki cannot tail come back as an empty 5xx rather than a
		// 400 (a metric expression did, through the Grafana Cloud OAuth proxy),
		// so the advice covers a bad query as well as an outage.
		return gcxerrors.DetailedError{
			Summary: gcxerrors.SummaryAPIError,
			Details: "Grafana could not open the Loki tail: " + refused.Error(),
			Parent:  refused,
			Suggestions: []string{
				"Check that Loki accepts the expression with gcx logs query EXPR --since 1m: a proxy in front of Grafana can report a rejected query as a gateway error",
				"Retry; the error may be transient",
			},
		}
	default:
		return gcxerrors.DetailedError{
			Summary: gcxerrors.SummaryEndpointNotAvailable,
			Details: "Live tailing is not available through this Grafana: " + refused.Error(),
			Parent:  refused,
			Suggestions: []string{
				"The Grafana server, or a proxy in front of it, did not accept the WebSocket upgrade the tail needs",
				"Poll instead: gcx logs query EXPR --since 1m",
			},
		}
	}
}

// tailDroppedInterval is the shortest gap between two human warnings about
// dropped lines. Loki reports drops on every frame while a busy tail falls
// behind, which would otherwise flood stderr.
const tailDroppedInterval = 5 * time.Second

// tailEmitter renders one invocation's tail: text or raw lines for people,
// typed JSONL for -o json and agent mode.
type tailEmitter struct {
	format string
	stdout *bufio.Writer
	stderr io.Writer
	now    func() time.Time
	// writeErr is the first stdout write failure. Once stdout is gone the
	// tail stops and no terminal event is attempted.
	writeErr error
	// droppedPending counts dropped lines not yet reported to a person, and
	// droppedReported is when they were last reported.
	droppedPending  int
	droppedReported time.Time
}

func newTailEmitter(stdout, stderr io.Writer, format string) *tailEmitter {
	if format == tailFormatAgents {
		format = tailFormatJSON
	}
	return &tailEmitter{format: format, stdout: bufio.NewWriter(stdout), stderr: stderr, now: time.Now}
}

// tailLogEvent is the JSONL line for one log entry.
type tailLogEvent struct {
	Type          string            `json:"type"`
	SchemaVersion string            `json:"schema_version"`
	Event         string            `json:"event"`
	Stream        map[string]string `json:"stream"`
	//nolint:embeddedstructfieldcheck // declared last so the envelope discriminators serialize first on every line
	loki.LogEntry
}

// tailReconnectEvent is the JSONL line announcing a reconnect attempt.
type tailReconnectEvent struct {
	Type          string `json:"type"`
	SchemaVersion string `json:"schema_version"`
	Event         string `json:"event"`
	Attempt       int    `json:"attempt"`
	MaxAttempts   int    `json:"maxAttempts"`
	DelayMs       int64  `json:"delayMs"`
	Cause         string `json:"cause"`
}

// tailDroppedEvent is the JSONL line reporting entries Loki discarded.
type tailDroppedEvent struct {
	Type          string `json:"type"`
	SchemaVersion string `json:"schema_version"`
	Event         string `json:"event"`
	Count         int    `json:"count"`
}

// tailEndEvent is the terminal JSONL line. Error is present exactly when OK
// is false.
type tailEndEvent struct {
	Type          string        `json:"type"`
	SchemaVersion string        `json:"schema_version"`
	OK            bool          `json:"ok"`
	Error         *tailEndError `json:"error,omitempty"`
}

type tailEndError struct {
	Summary  string `json:"summary"`
	Details  string `json:"details"`
	ExitCode int    `json:"exitCode"`
}

func (e *tailEmitter) handler() loki.TailHandler {
	return loki.TailHandler{
		Entries:      e.entries,
		Dropped:      e.dropped,
		Reconnecting: e.reconnecting,
	}
}

func (e *tailEmitter) entries(stream loki.StreamEntry) error {
	if e.writeErr != nil {
		return e.writeErr
	}
	var err error
	switch e.format {
	case tailFormatJSON:
		for _, entry := range stream.Values {
			if err = e.jsonLine(tailLogEvent{
				Type:          cmdio.StreamEventType,
				SchemaVersion: cmdio.StreamSchemaVersion,
				Event:         "log",
				Stream:        stream.Stream,
				LogEntry:      entry,
			}); err != nil {
				break
			}
		}
	case tailFormatRaw:
		err = loki.FormatTailRaw(e.stdout, stream)
	default:
		err = loki.FormatTailText(e.stdout, stream)
	}
	if err == nil {
		err = e.stdout.Flush()
	}
	if err != nil {
		e.writeErr = err
	}
	return err
}

func (e *tailEmitter) dropped(count int) {
	if e.format != tailFormatJSON {
		e.droppedPending += count
		if now := e.now(); now.Sub(e.droppedReported) >= tailDroppedInterval {
			e.reportDropped()
			e.droppedReported = now
		}
		return
	}
	e.recordWrite(e.jsonLine(tailDroppedEvent{
		Type:          cmdio.StreamEventType,
		SchemaVersion: cmdio.StreamSchemaVersion,
		Event:         "dropped",
		Count:         count,
	}))
}

// reportDropped warns a person about the dropped lines not yet reported.
func (e *tailEmitter) reportDropped() {
	if e.droppedPending == 0 {
		return
	}
	cmdio.Warning(e.stderr, "Loki dropped %d log lines because the tail could not keep up; narrow the selector to see every line", e.droppedPending)
	e.droppedPending = 0
}

func (e *tailEmitter) reconnecting(r loki.TailReconnect) {
	if e.format != tailFormatJSON {
		cmdio.Warning(e.stderr, "tail connection lost (%v); reconnecting in %s (attempt %d of %d)", r.Cause, r.Delay, r.Attempt, r.MaxAttempts)
		return
	}
	e.recordWrite(e.jsonLine(tailReconnectEvent{
		Type:          cmdio.StreamEventType,
		SchemaVersion: cmdio.StreamSchemaVersion,
		Event:         "reconnect",
		Attempt:       r.Attempt,
		MaxAttempts:   r.MaxAttempts,
		DelayMs:       r.Delay.Milliseconds(),
		Cause:         fmt.Sprint(r.Cause),
	}))
}

// finish reports how the tail ended and returns the command's error, after
// warning about any dropped lines not yet reported. A nil runErr succeeds. In
// text and raw modes any other outcome is returned for ordinary error
// reporting, with a reconnect refusal converted like a refused open. In JSON
// mode the terminal gcx.stream_end line is written first, with the summary
// and exit code of the outcome, and the outcome is returned as an
// EmittedError with that exit code. A stdout write failure is returned as is.
func (e *tailEmitter) finish(ctx context.Context, runErr error) error {
	e.reportDropped()
	if e.writeErr != nil {
		return e.writeErr
	}
	if runErr == nil {
		if e.format != tailFormatJSON {
			return nil
		}
		return e.end(nil)
	}
	if tailConnectionError(runErr) {
		runErr = tailOpenError(runErr)
	}
	if e.format != tailFormatJSON {
		return runErr
	}
	outcome := tailOutcome(ctx, runErr)
	if err := e.end(&outcome); err != nil {
		return err
	}
	return gcxerrors.NewEmittedError(outcome.ExitCode, runErr)
}

// tailOutcome classifies how a failed or interrupted tail ended, using the
// exit codes the ordinary error converter assigns to the same errors.
func tailOutcome(ctx context.Context, err error) tailEndError {
	outcome := tailEndError{
		Summary:  gcxerrors.SummaryUnexpectedError,
		Details:  err.Error(),
		ExitCode: gcxerrors.ExitGeneralError,
	}
	if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.Cause(ctx))) {
		outcome.Summary = gcxerrors.SummaryOperationCancelled
		outcome.Details = "the tail was interrupted"
		outcome.ExitCode = gcxerrors.ExitCancelled
		return outcome
	}
	if detailed, ok := errors.AsType[gcxerrors.DetailedError](err); ok {
		outcome.Summary = detailed.Summary
		if detailed.Details != "" {
			outcome.Details = detailed.Details
		}
		if detailed.ExitCode != nil {
			outcome.ExitCode = *detailed.ExitCode
		}
		return outcome
	}
	if statusErr, ok := errors.AsType[*gcxerrors.HTTPStatusError](err); ok {
		outcome.Summary = gcxerrors.SummaryAuthenticationFailed
		if statusErr.Status == http.StatusForbidden {
			outcome.Summary = gcxerrors.SummaryAuthorizationFailed
		}
		outcome.ExitCode = gcxerrors.ExitAuthFailure
		return outcome
	}
	if _, ok := errors.AsType[*loki.TailLostError](err); ok {
		outcome.Summary = gcxerrors.SummaryNetworkError
	}
	return outcome
}

func (e *tailEmitter) end(endErr *tailEndError) error {
	if err := e.jsonLine(tailEndEvent{
		Type:          cmdio.StreamEndType,
		SchemaVersion: cmdio.StreamSchemaVersion,
		OK:            endErr == nil,
		Error:         endErr,
	}); err != nil {
		return err
	}
	return e.stdout.Flush()
}

// recordWrite keeps the first stdout failure from a notice and flushes the
// notice so it is not held back until the next log line.
func (e *tailEmitter) recordWrite(err error) {
	if err == nil {
		err = e.stdout.Flush()
	}
	if err != nil && e.writeErr == nil {
		e.writeErr = err
	}
}

func (e *tailEmitter) jsonLine(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encoding JSON line: %w", err)
	}
	_, err = e.stdout.Write(append(b, '\n'))
	return err
}
