package tape9

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// MaxAppendAfterBytes is the maximum raw payload of one conditional batch.
// Compression never expands this limit. Oversized batches are not split.
const MaxAppendAfterBytes = 32 << 20

const maxAppendAfterPayloadBytes = MaxAppendAfterBytes + (64 << 10)

// AppendAfterOptions defines one immutable batch and its required predecessor.
type AppendAfterOptions struct {
	// After is the previous successful AppendID. Empty starts the conditional
	// chain, even when the Tape already contains ordinary appended content.
	After string
	// AppendID is a unique, never-reused batch identity. Empty generates an ID
	// once per call, returned even on error. Persist it with After and payload
	// before sending when recovery must survive caller process replacement.
	AppendID string
	// RetainMode and Compression select the new Tape's storage policy. An
	// existing Tape retains its compression, just as with ordinary Append.
	RetainMode RetainMode
	// Compression selects the format when creating a Tape.
	Compression Compression
	// UsageScope associates the Tape with a caller-owned accounting scope.
	UsageScope string
}

// AppendAfterResult identifies the attempted batch, including when an error
// leaves its commit uncertain. Only a nil error acknowledges the append.
type AppendAfterResult struct {
	// TapeID is the requested Tape identity.
	TapeID string `json:"tape_id"`
	// AppendID is the stable identity to reuse if this call needs recovery.
	AppendID string `json:"append_id"`
	// LogicalBytes is the attempted raw payload size, not proof of acceptance.
	LogicalBytes int64 `json:"logical_bytes"`
	// Offsets is where the accepted batch sits among the offsets ReadRange
	// reads: From where its first byte was appended and To after its last,
	// equal for an empty batch. An exact retry reports the same Offsets. It is
	// nil on error, or when the Tape's offsets are unknown because retention
	// hid bytes before Tape counted their size.
	Offsets *Span `json:"offsets,omitempty"`
}

// AppendConflictError reports the current tail when a conditional batch conflicts.
// It never authorizes resending the same content with a different predecessor.
type AppendConflictError struct {
	// TailID was the current batch at the server conflict boundary.
	TailID string
	// TailOffsets is the tail batch's offsets, as AppendAfterResult.Offsets
	// reports them, or nil when unknown. A conflict whose TailID is the
	// caller's own batch thus still tells where that batch was appended.
	TailOffsets *Span
	cause       *HTTPError
}

// Error implements error.
func (e *AppendConflictError) Error() string {
	return fmt.Sprintf("conditional append conflict: current tail is %q", e.TailID)
}

// Unwrap preserves the underlying HTTP response for transport diagnostics.
func (e *AppendConflictError) Unwrap() error { return e.cause }

// AppendState identifies the last successful conditional append, independently of ordinary writes.
type AppendState struct {
	// TailID is empty until the first successful AppendAfter, even on a nonempty Tape.
	TailID string `json:"tail_id"`
	// TailOffsets is the tail batch's offsets, as AppendAfterResult.Offsets
	// reports them, or nil when there is no tail or its offsets are unknown.
	TailOffsets *Span `json:"tail_offsets,omitempty"`
}

// AppendState reads a Tape's tail without creating it or reading its content.
// Retention does not change this state. Deleted Tapes return an error.
func (c *Client) AppendState(ctx context.Context, spaceID, tapeID string) (AppendState, error) {
	if !IsValidID(spaceID) || !IsValidID(tapeID) {
		return AppendState{}, fmt.Errorf("invalid space_id or tape_id")
	}
	var state AppendState
	err := c.doWithRetry(ctx, func(attemptCtx context.Context) error {
		attemptCtx, cancel := context.WithTimeout(attemptCtx, c.requestTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet,
			c.endpointURL("v1", "spaces", url.PathEscape(spaceID), "tapes", url.PathEscape(tapeID), "append-state"), nil)
		if err != nil {
			return err
		}
		c.applySpaceSecret(req)
		resp, err := c.http.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return readResponseError(resp)
		}
		var body struct {
			TailID *string `json:"tail_id"`
			Start  *int64  `json:"start"`
			End    *int64  `json:"end"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			return err
		}
		offsets, ok := appendOffsets(body.Start, body.End)
		if body.TailID == nil || (*body.TailID != "" && !IsValidID(*body.TailID)) || !ok {
			return fmt.Errorf("invalid append state response")
		}
		state = AppendState{TailID: *body.TailID, TailOffsets: offsets}
		return nil
	})
	return state, err
}

// AppendAfter atomically appends one finite batch after opts.After. A missing
// Tape is created when needed; existing content is preserved. Ordinary Append
// and Capture remain allowed and never check or change the conditional tail.
//
// Keep one unacknowledged batch per logical writer. An exact retry of the latest
// batch succeeds; older retries conflict. Empty content still advances the tail.
// All retries use the same ID, predecessor and encoded content. The SDK never
// follows a conflicting tail or splits a batch. Once any AppendAfter succeeds,
// the Tape ID cannot be reused after deletion; replacements need new Tape IDs.
// Until then, ordinary delete/recreate semantics still apply.
func (c *Client) AppendAfter(ctx context.Context, spaceID, tapeID string, payload []byte, opts AppendAfterOptions) (AppendAfterResult, error) {
	result := AppendAfterResult{TapeID: tapeID, AppendID: opts.AppendID, LogicalBytes: int64(len(payload))}
	if !IsValidID(spaceID) || !IsValidID(tapeID) {
		return result, fmt.Errorf("invalid space_id or tape_id")
	}
	if (opts.After != "" && !IsValidID(opts.After)) || (opts.AppendID != "" && !IsValidID(opts.AppendID)) || (opts.AppendID != "" && opts.AppendID == opts.After) {
		return result, fmt.Errorf("invalid append_id or predecessor")
	}
	if len(payload) > MaxAppendAfterBytes {
		return result, fmt.Errorf("conditional payload exceeds %d raw bytes", MaxAppendAfterBytes)
	}
	format, err := opts.Compression.payloadFormat()
	if err != nil {
		return result, err
	}
	tapeOptions := createTapeOptions{
		RetainMode: opts.RetainMode, PayloadFormat: format, UsageScope: opts.UsageScope,
	}
	if err := tapeOptions.validate(); err != nil {
		return result, err
	}
	if result.AppendID == "" {
		result.AppendID, err = NewIdempotencyKey()
		if err != nil {
			return result, err
		}
		// Stream retry keys allow a leading '-', but Tape batch IDs do not.
		result.AppendID = "batch_" + result.AppendID
	}

	// A Tape that accepted an AppendAfter can never be recreated, so its
	// format stays valid until the Tape disappears from the server entirely.
	key := spaceID + "\x00" + tapeID
	// A nonempty scope must be bound or checked by create/reuse unless an
	// earlier successful call already confirmed that immutable scope.
	if pinned, ok := c.pinnedTapes.Get(key); ok && (opts.UsageScope == "" || opts.UsageScope == pinned.usageScope) {
		result.Offsets, err = c.putAppendAfter(ctx, spaceID, tapeID, payload, opts.After, result.AppendID, pinned.format)
		// Only the API's own 404 proves the Tape is gone; a proxy's 404 stays an error.
		if message, ok := httpAPIErrorMessage(err, http.StatusNotFound); !ok || (message != "tape not found" && message != "space not found") {
			return result, err
		}
		c.pinnedTapes.Remove(key)
	}
	_, format, err = c.createOrReuseAppendTape(ctx, spaceID, tapeID, tapeOptions)
	if err != nil {
		return result, err
	}
	result.Offsets, err = c.putAppendAfter(ctx, spaceID, tapeID, payload, opts.After, result.AppendID, format)
	if err == nil {
		c.pinnedTapes.Add(key, pinnedTape{format: format, usageScope: opts.UsageScope})
	}
	return result, err
}

// putAppendAfter sends one encoded batch to an existing Tape and returns its
// offsets.
func (c *Client) putAppendAfter(ctx context.Context, spaceID, tapeID string, payload []byte, after, appendID string, format payloadFormat) (*Span, error) {
	var encoded []byte
	if format == payloadFormatFramedZstdV1 && len(payload) > 0 {
		encoder, err := newFramedZstdEncoder()
		if err != nil {
			return nil, err
		}
		defer encoder.Close()
		// Preserve the existing read format's bounded frames, but send all of
		// them in one HTTP request and one commit, never separate appends.
		for start := 0; start < len(payload); start += defaultFramedZstdRawWindowBytes {
			end := min(start+defaultFramedZstdRawWindowBytes, len(payload))
			encoded = append(encoded, encodeFramedZstdChunk(payload[start:end], encoder)...)
		}
	} else {
		encoded = bytes.Clone(payload)
	}
	if len(encoded) > maxAppendAfterPayloadBytes {
		return nil, fmt.Errorf("conditional payload exceeds %d stored bytes", maxAppendAfterPayloadBytes)
	}
	var offsets *Span
	err := c.doWithRetry(ctx, func(attemptCtx context.Context) error {
		attemptCtx, cancel := context.WithTimeout(attemptCtx, c.requestTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(attemptCtx, http.MethodPut,
			c.endpointURL("v1", "spaces", url.PathEscape(spaceID), "tapes", url.PathEscape(tapeID), "appends", url.PathEscape(appendID)), bytes.NewReader(encoded))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("X-Tape9-After", after)
		c.applySpaceSecret(req)
		resp, err := c.http.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return readResponseError(resp)
		}
		var body struct {
			AppendID string `json:"append_id"`
			Start    *int64 `json:"start"`
			End      *int64 `json:"end"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			return err
		}
		if body.AppendID != appendID {
			return fmt.Errorf("append response does not identify this batch")
		}
		var ok bool
		if offsets, ok = appendOffsets(body.Start, body.End); !ok {
			return fmt.Errorf("append response has invalid offsets")
		}
		return nil
	})
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusConflict {
		var body struct {
			Code   string  `json:"code"`
			TailID *string `json:"tail_id"`
			Start  *int64  `json:"start"`
			End    *int64  `json:"end"`
		}
		if json.Unmarshal([]byte(httpErr.Body), &body) == nil && body.Code == "append_conflict" && body.TailID != nil {
			if tailOffsets, ok := appendOffsets(body.Start, body.End); ok {
				err = &AppendConflictError{TailID: *body.TailID, TailOffsets: tailOffsets, cause: httpErr}
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return offsets, nil
}

// appendOffsets reads a batch's offsets from a response's start and end,
// which a Tape with unknown offsets omits. It reports false for a response
// that is not one of these two shapes.
func appendOffsets(start, end *int64) (*Span, bool) {
	if start == nil && end == nil {
		return nil, true
	}
	if start == nil || end == nil || *start < 0 || *end < *start {
		return nil, false
	}
	return &Span{From: *start, To: *end}, true
}
