package tape9

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"
)

// End is the to offset that makes ReadRange read through the tape's end.
const End int64 = math.MaxInt64

// logicalStartHeader gives, on a partial part's response, the offset where
// the body's first record starts: at or before the part's window.
const logicalStartHeader = "Tape9-Logical-Start"

// Span is the run of offsets [From, To).
type Span struct {
	// From is the span's first offset.
	From int64 `json:"from"`

	// To is the offset after the span's last byte.
	To int64 `json:"to"`
}

// ReadRange writes the visible bytes between offsets from and to of what was
// appended to the tape to w. End as to reads through the tape's end.
//
// An offset counts the bytes appended to the tape, uncompressed, from the
// incarnation's first byte. Retention hides one run of offsets, reported as
// ReadResult.Hidden, and never renumbers the rest, so a caller can record
// offsets as it appends and read them back later.
//
// ReadRange downloads about the range, not the whole tape. The bytes written
// start at from, or at Hidden.To when from falls inside the hidden run; bytes
// before Hidden.From are followed directly by those from Hidden.To. A range
// wholly inside the hidden run, or past the end, writes nothing.
// ReadRange(0, End) writes what Read writes.
//
// A missing space or tape is an error, as for Read. A tape whose offsets are
// unknown, because retention hid bytes before Tape counted their size, fails
// with a 409 HTTPError.
func (c *Client) ReadRange(ctx context.Context, spaceID, tapeID string, from, to int64, w io.Writer) (ReadResult, error) {
	if !IsValidID(spaceID) {
		return ReadResult{}, fmt.Errorf("invalid space_id: %q", spaceID)
	}
	if !IsValidID(tapeID) {
		return ReadResult{}, fmt.Errorf("invalid tape_id: %q", tapeID)
	}
	if from < 0 || to < from {
		return ReadResult{}, fmt.Errorf("invalid range: %d to %d", from, to)
	}

	content, contentURL, contentDuration, err := c.content(ctx, spaceID, tapeID, contentOptions{
		from: contentFromStart, ranged: true, logicalFrom: from, logicalTo: to,
	})
	if err != nil {
		return ReadResult{}, err
	}
	// A server that predates ranged reads ignores the range and lists the
	// whole tape without offsets.
	if content.LogicalEnd == nil {
		return ReadResult{}, fmt.Errorf("tape9 server does not support ranged reads")
	}
	format, err := storedPayloadFormat(content.PayloadFormat)
	if err != nil {
		return ReadResult{}, err
	}
	targets := make([]segmentTarget, len(content.Parts))
	for index, part := range content.Parts {
		if part.LogicalStart == nil || part.LogicalBytes == nil || *part.LogicalBytes <= 0 {
			return ReadResult{}, fmt.Errorf("content part missing its offsets")
		}
		if !part.Partial && part.ByteCount <= 0 {
			return ReadResult{}, fmt.Errorf("content part invalid byte_count: %d", part.ByteCount)
		}
		targets[index], err = resolveSegmentTarget(contentURL, part.URL)
		if err != nil {
			return ReadResult{}, fmt.Errorf("parse content part url: %w", err)
		}
	}

	end, hidden := content.offsets()
	result := ReadResult{
		Closed:        content.Closed,
		TotalBytes:    content.TotalBytes,
		RetainApplied: content.RetainApplied,
		DroppedBytes:  content.DroppedBytes,
		Metrics:       ReadMetrics{Content: contentDuration, SegmentCount: len(content.Parts), SegmentSourceCounts: segmentSourceCounts(content.Parts)},
		End:           end,
		Hidden:        hidden,
		ResumeToken:   ResumeToken{raw: content.ResumeToken},
	}
	var decoder zstdDecoder
	if format == payloadFormatFramedZstdV1 {
		framed, err := newFramedZstdDecoder()
		if err != nil {
			return ReadResult{}, err
		}
		defer framed.Close()
		decoder = framed
	}
	startedAt := time.Now()
	// Parts are fetched in batches of parallel downloads and written in
	// order, as Read does. A whole part streams through Read's download path,
	// spilling to a temporary file when large; a partial part, at most one
	// Segment of records, is decoded in memory and cut to its window.
	for first := 0; first < len(content.Parts); first += defaultReadConcurrency {
		parts := content.Parts[first:min(first+defaultReadConcurrency, len(content.Parts))]
		stored := make([]io.ReadCloser, len(parts))
		windows := make([][]byte, len(parts))
		windowStoredBytes := make([]int64, len(parts))
		fetchStartedAt := time.Now()
		group, groupCtx := errgroup.WithContext(ctx)
		for index, part := range parts {
			target := targets[first+index]
			group.Go(func() (err error) {
				if part.Partial {
					windows[index], windowStoredBytes[index], err = c.readPartialWindow(groupCtx, target, part, format)
					return err
				}
				stored[index], err = c.downloadSegment(groupCtx, target.url, part.ByteCount, target.needsSecret)
				return err
			})
		}
		if err := group.Wait(); err != nil {
			closeSegmentPayloads(stored)
			return ReadResult{}, err
		}
		result.Metrics.SegmentFetch += time.Since(fetchStartedAt)
		for index, part := range parts {
			if part.Partial {
				result.Metrics.SegmentBytes += windowStoredBytes[index]
				err = writePayload(w, windows[index])
			} else {
				result.Metrics.SegmentBytes += part.ByteCount
				err = writeWholePart(w, stored[index], part, format, decoder)
			}
			if err != nil {
				closeSegmentPayloads(stored[index:])
				return ReadResult{}, err
			}
		}
	}
	result.Metrics.Total = contentDuration + time.Since(startedAt)
	return result, nil
}

// writeWholePart decodes a whole part's stored payload to w and closes it,
// failing when it does not decode to exactly the part's listed size.
func writeWholePart(w io.Writer, stored io.ReadCloser, part contentPart, format payloadFormat, decoder zstdDecoder) error {
	counted := &countingWriter{w: w}
	err := writeSegmentPayload(counted, stored, format, decoder)
	if closeErr := stored.Close(); err == nil {
		err = closeErr
	}
	if err == nil && counted.n != *part.LogicalBytes {
		err = fmt.Errorf("content part at offset %d decoded %d bytes, want %d", *part.LogicalStart, counted.n, *part.LogicalBytes)
	}
	return err
}

// countingWriter counts the bytes written through it.
type countingWriter struct {
	w io.Writer
	n int64
}

// Write implements io.Writer.
func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// readPartialWindow downloads a partial part, whole stored records around its
// window starting at its Tape9-Logical-Start, and returns exactly the decoded
// bytes of its window [LogicalStart, LogicalStart+LogicalBytes), with the
// stored byte count it downloaded.
func (c *Client) readPartialWindow(ctx context.Context, target segmentTarget, part contentPart, format payloadFormat) ([]byte, int64, error) {
	var decoder zstdDecoder
	if format == payloadFormatFramedZstdV1 {
		framed, err := newFramedZstdDecoder()
		if err != nil {
			return nil, 0, err
		}
		defer framed.Close()
		decoder = framed
	}
	var stored []byte
	var recordsStart int64
	err := c.doWithRetry(ctx, func(attemptCtx context.Context) error {
		attemptCtx, cancel := context.WithTimeout(attemptCtx, c.requestTimeout)
		defer cancel()

		req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, target.url.String(), nil)
		if err != nil {
			return err
		}
		if target.needsSecret {
			c.applySpaceSecret(req)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return readResponseError(resp)
		}
		if recordsStart, err = strconv.ParseInt(resp.Header.Get(logicalStartHeader), 10, 64); err != nil {
			return fmt.Errorf("partial content part has invalid %s: %q", logicalStartHeader, resp.Header.Get(logicalStartHeader))
		}
		// The server sends an exact Content-Length, so a short body is a
		// transport failure to retry; a proxy may drop the length, so read to
		// the end then, within the most one Segment can hold.
		if resp.ContentLength >= 0 {
			stored, err = readSegmentPayload(resp.Body, resp.ContentLength)
			return err
		}
		stored, err = io.ReadAll(io.LimitReader(resp.Body, maxFramedZstdDecodedBytes+1))
		if err == nil && len(stored) > maxFramedZstdDecodedBytes {
			err = fmt.Errorf("partial content part exceeds %d bytes", maxFramedZstdDecodedBytes)
		}
		return err
	})
	if err != nil {
		return nil, 0, err
	}

	var decoded bytes.Buffer
	if err := writeSegmentPayload(&decoded, bytes.NewReader(stored), format, decoder); err != nil {
		return nil, 0, err
	}
	from := *part.LogicalStart - recordsStart
	to := from + *part.LogicalBytes
	if from < 0 || to > int64(decoded.Len()) {
		return nil, 0, fmt.Errorf("content part decodes to offsets %d-%d, not covering %d-%d",
			recordsStart, recordsStart+int64(decoded.Len()), *part.LogicalStart, *part.LogicalStart+*part.LogicalBytes)
	}
	return decoded.Bytes()[from:to], int64(len(stored)), nil
}
