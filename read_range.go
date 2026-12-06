package tape9

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"time"
)

// Piece is a run of a tape's payload that starts at Position.
//
// A position is a byte offset into the tape's payload as it was appended,
// counted from the incarnation's first byte. Retention hides a run of bytes
// but never renumbers the rest, so a position names the same byte while the
// incarnation lives.
type Piece struct {
	// Position is the position of Data's first byte.
	Position int64

	// Data is the payload from Position on.
	Data []byte
}

// RangeResult describes one ReadRange or ReadTail.
type RangeResult struct {
	// Pieces are the visible bytes of the range in order. Retention dropped the
	// bytes between two consecutive pieces.
	Pieces []Piece

	// First is the position of the tape's first visible byte, so a range whose
	// first piece starts there has nothing visible before it.
	First int64

	// End is the position after the tape's last byte.
	End int64

	// ResumeToken continues after End. Only ReadTail sets it.
	ResumeToken ResumeToken

	// Closed reports that the tape no longer accepts new bytes.
	Closed bool

	// RetainApplied reports whether retention hides bytes of the tape.
	RetainApplied bool

	// DroppedBytes is the number of stored payload bytes hidden by retention.
	DroppedBytes int64

	// Metrics reports content and download timings for this read.
	Metrics ReadMetrics
}

// ReadRange reads the visible bytes between positions from and to. It
// downloads and decodes only what holds them.
func (c *Client) ReadRange(ctx context.Context, spaceID, tapeID string, from, to int64) (RangeResult, error) {
	if from < 0 || to < from {
		return RangeResult{}, fmt.Errorf("invalid range: %d to %d", from, to)
	}
	result, err := c.readRange(ctx, spaceID, tapeID, false, func(int64) (int64, int64) { return from, to })
	if err != nil {
		return RangeResult{}, err
	}
	result.ResumeToken = ResumeToken{}
	return result, nil
}

// ReadTail reads the last n bytes of the tape, or every visible byte when
// there are fewer, and returns the ResumeToken that continues after them.
//
// allowMissing treats a missing space or tape as an empty tape, as
// PullOptions.AllowMissing does.
func (c *Client) ReadTail(ctx context.Context, spaceID, tapeID string, n int64, allowMissing bool) (RangeResult, error) {
	if n <= 0 {
		return RangeResult{}, fmt.Errorf("tail length must be > 0")
	}
	return c.readRange(ctx, spaceID, tapeID, allowMissing, func(end int64) (int64, int64) { return max(end-n, 0), end })
}

// placedSegment is one visible Segment, placed at its position and addressed
// inside the part that serves it.
type placedSegment struct {
	position     int64
	logicalBytes int64
	storedBytes  int64
	target       segmentTarget
	partStart    int64
	wholePart    bool
}

// readRange reads the range span returns for the tape's end position.
func (c *Client) readRange(ctx context.Context, spaceID, tapeID string, allowMissing bool, span func(end int64) (int64, int64)) (RangeResult, error) {
	if !IsValidID(spaceID) {
		return RangeResult{}, fmt.Errorf("invalid space_id: %q", spaceID)
	}
	if !IsValidID(tapeID) {
		return RangeResult{}, fmt.Errorf("invalid tape_id: %q", tapeID)
	}
	content, contentURL, contentDuration, err := c.content(ctx, spaceID, tapeID, contentOptions{from: contentFromStart, allowMissing: allowMissing})
	if err != nil {
		return RangeResult{}, err
	}
	format, targets, err := prepareContentDownload(contentURL, content)
	if err != nil {
		return RangeResult{}, err
	}
	segments, err := placeSegments(content.Parts, targets)
	if err != nil {
		return RangeResult{}, err
	}
	result := RangeResult{
		ResumeToken:   ResumeToken{raw: content.ResumeToken},
		Closed:        content.Closed,
		RetainApplied: content.RetainApplied,
		DroppedBytes:  content.DroppedBytes,
		Metrics:       ReadMetrics{Content: contentDuration, SegmentSourceCounts: segmentSourceCounts(content.Parts)},
	}
	if len(segments) > 0 {
		last := segments[len(segments)-1]
		result.First, result.End = segments[0].position, last.position+last.logicalBytes
	}
	from, to := span(result.End)

	var decoder zstdDecoder
	if format == payloadFormatFramedZstdV1 {
		framed, err := newFramedZstdDecoder()
		if err != nil {
			return RangeResult{}, err
		}
		defer framed.Close()
		decoder = framed
	}
	startedAt := time.Now()
	for _, segment := range segments {
		if segment.position+segment.logicalBytes <= from || segment.position >= to {
			continue
		}
		fetchStartedAt := time.Now()
		stored, err := c.downloadPlacedSegment(ctx, segment)
		if err != nil {
			return RangeResult{}, err
		}
		result.Metrics.SegmentFetch += time.Since(fetchStartedAt)
		result.Metrics.SegmentCount++
		result.Metrics.SegmentBytes += segment.storedBytes
		var decoded bytes.Buffer
		if err := writeSegmentPayload(&decoded, bytes.NewReader(stored), format, decoder); err != nil {
			return RangeResult{}, fmt.Errorf("segment at position %d: %w", segment.position, err)
		}
		if int64(decoded.Len()) != segment.logicalBytes {
			return RangeResult{}, fmt.Errorf("segment at position %d decoded %d bytes, want %d", segment.position, decoded.Len(), segment.logicalBytes)
		}
		data := decoded.Bytes()[max(from-segment.position, 0):min(to-segment.position, segment.logicalBytes)]
		position := max(from, segment.position)
		if count := len(result.Pieces); count > 0 && result.Pieces[count-1].Position+int64(len(result.Pieces[count-1].Data)) == position {
			result.Pieces[count-1].Data = append(result.Pieces[count-1].Data, data...)
			continue
		}
		result.Pieces = append(result.Pieces, Piece{Position: position, Data: data})
	}
	result.Metrics.Total = contentDuration + time.Since(startedAt)
	return result, nil
}

// placeSegments lists a snapshot's Segments in tape order at the positions
// their parts report.
func placeSegments(parts []contentPart, targets []segmentTarget) ([]placedSegment, error) {
	var segments []placedSegment
	for index, part := range parts {
		if part.Position == nil || len(part.Segments) == 0 {
			return nil, fmt.Errorf("tape does not report positions")
		}
		position, partStart := *part.Position, int64(0)
		for _, segment := range part.Segments {
			segments = append(segments, placedSegment{
				position:     position,
				logicalBytes: segment.LogicalBytes,
				storedBytes:  segment.StoredBytes,
				target:       targets[index],
				partStart:    partStart,
				wholePart:    len(part.Segments) == 1,
			})
			position += segment.LogicalBytes
			partStart += segment.StoredBytes
		}
		if partStart != part.ByteCount {
			return nil, fmt.Errorf("content part segments hold %d stored bytes, byte_count is %d", partStart, part.ByteCount)
		}
	}
	return segments, nil
}

// downloadPlacedSegment downloads one Segment's stored bytes, with a Range
// request when its part serves other Segments too.
func (c *Client) downloadPlacedSegment(ctx context.Context, segment placedSegment) ([]byte, error) {
	var stored []byte
	err := c.doWithRetry(ctx, func(attemptCtx context.Context) error {
		attemptCtx, cancel := context.WithTimeout(attemptCtx, c.requestTimeout)
		defer cancel()

		req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, segment.target.url.String(), nil)
		if err != nil {
			return err
		}
		if segment.target.needsSecret {
			c.applySpaceSecret(req)
		}
		want := http.StatusOK
		if !segment.wholePart {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", segment.partStart, segment.partStart+segment.storedBytes-1))
			want = http.StatusPartialContent
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			return readResponseError(resp)
		}
		stored, err = readSegmentPayload(resp.Body, segment.storedBytes)
		return err
	})
	if err != nil {
		return nil, err
	}
	return stored, nil
}
