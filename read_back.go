package tape9

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/http"
	"time"
)

// Frame is a run of a tape's payload that decodes on its own: one appended
// chunk of a framed-zstd tape, or one Segment of an identity tape.
//
// Offset is the absolute stored offset of the frame's first byte. Retention
// hides whole Segments but never renumbers the rest, so an Offset names the
// same bytes for as long as the tape incarnation lives. Frames follow the
// appended bytes, not their content: a frame may end inside a line that the
// next frame finishes.
type Frame struct {
	// Offset is the absolute stored offset of the frame in its tape.
	Offset int64

	// StoredBytes is the frame's stored length, so the next frame of the same
	// run of visible Segments starts at Offset+StoredBytes.
	StoredBytes int64

	// Data is the frame's decoded payload.
	Data []byte
}

// ReadBackResult describes the frames one ReadLatest or ReadBefore returned.
type ReadBackResult struct {
	// Frames are the returned frames, oldest first. Consecutive frames are
	// adjacent except where retention hides the Segments between them.
	Frames []Frame

	// Start reports that Frames begin at the first visible frame, so nothing
	// visible precedes them.
	Start bool

	// ResumeToken continues after the visible end. Only ReadLatest sets it.
	ResumeToken ResumeToken

	// Closed reports that the tape no longer accepts new bytes.
	Closed bool

	// TotalBytes is the total stored byte count in the current tape incarnation.
	TotalBytes int64

	// RetainApplied reports whether retention hides Segments of the tape.
	RetainApplied bool

	// DroppedBytes is the number of stored payload bytes hidden by retention.
	DroppedBytes int64

	// Metrics reports content and Segment download timings for this read.
	Metrics ReadMetrics
}

// ReadLatest reads the frames that end the tape's visible payload: the fewest
// latest frames whose decoded bytes reach minBytes, or every visible frame
// when there are fewer. It downloads only the Segments holding those frames
// and decodes only those frames. The ResumeToken continues after them.
//
// allowMissing treats a missing space or tape as an empty tape, as
// PullOptions.AllowMissing does.
func (c *Client) ReadLatest(ctx context.Context, spaceID, tapeID string, minBytes int64, allowMissing bool) (ReadBackResult, error) {
	result, err := c.readBack(ctx, spaceID, tapeID, -1, minBytes, allowMissing)
	if err != nil {
		return ReadBackResult{}, err
	}
	return result, nil
}

// ReadBefore reads the frames that precede before, the Offset of a frame an
// earlier read returned: the fewest frames ending at it whose decoded bytes
// reach minBytes, or every visible frame before it when there are fewer.
// Frames that retention hid since are skipped; the read continues with the
// visible frames before them.
func (c *Client) ReadBefore(ctx context.Context, spaceID, tapeID string, before, minBytes int64) (ReadBackResult, error) {
	if before < 0 {
		return ReadBackResult{}, fmt.Errorf("invalid frame offset: %d", before)
	}
	result, err := c.readBack(ctx, spaceID, tapeID, before, minBytes, false)
	if err != nil {
		return ReadBackResult{}, err
	}
	result.ResumeToken = ResumeToken{}
	return result, nil
}

// visibleSegment is one Segment of a content snapshot, addressed inside the
// part that serves it.
type visibleSegment struct {
	offset      int64
	storedBytes int64
	target      segmentTarget
	partStart   int64
	wholePart   bool
}

// readBack reads the frames before the stored offset before, or before the
// visible end when before is negative.
func (c *Client) readBack(ctx context.Context, spaceID, tapeID string, before, minBytes int64, allowMissing bool) (ReadBackResult, error) {
	if !IsValidID(spaceID) {
		return ReadBackResult{}, fmt.Errorf("invalid space_id: %q", spaceID)
	}
	if !IsValidID(tapeID) {
		return ReadBackResult{}, fmt.Errorf("invalid tape_id: %q", tapeID)
	}
	if minBytes <= 0 {
		return ReadBackResult{}, fmt.Errorf("min bytes must be > 0")
	}
	content, contentURL, contentDuration, err := c.content(ctx, spaceID, tapeID, contentOptions{from: contentFromStart, allowMissing: allowMissing})
	if err != nil {
		return ReadBackResult{}, err
	}
	format, targets, err := prepareContentDownload(contentURL, content)
	if err != nil {
		return ReadBackResult{}, err
	}
	segments, err := visibleSegments(content.Parts, targets)
	if err != nil {
		return ReadBackResult{}, err
	}
	var decoder zstdDecoder
	if format == payloadFormatFramedZstdV1 {
		framed, err := newFramedZstdDecoder()
		if err != nil {
			return ReadBackResult{}, err
		}
		defer framed.Close()
		decoder = framed
	}

	metrics := ReadMetrics{Content: contentDuration, SegmentSourceCounts: segmentSourceCounts(content.Parts)}
	startedAt := time.Now()
	var frames []Frame
	var decodedBytes int64
	start := true
	// Walk Segments from the latest one that starts before the limit,
	// decoding their frames latest first until enough bytes are decoded.
segments:
	for index := len(segments) - 1; index >= 0; index-- {
		segment := segments[index]
		if before >= 0 && segment.offset >= before {
			continue
		}
		fetchStartedAt := time.Now()
		stored, err := c.downloadVisibleSegment(ctx, segment)
		if err != nil {
			return ReadBackResult{}, err
		}
		metrics.SegmentFetch += time.Since(fetchStartedAt)
		metrics.SegmentCount++
		metrics.SegmentBytes += segment.storedBytes
		bounds, err := frameBounds(stored, format)
		if err != nil {
			return ReadBackResult{}, fmt.Errorf("segment at %d: %w", segment.offset, err)
		}
		for frame := len(bounds) - 1; frame >= 0; frame-- {
			bound := bounds[frame]
			offset := segment.offset + bound.start
			if before >= 0 && offset >= before {
				continue
			}
			if before >= 0 && offset+bound.length > before {
				return ReadBackResult{}, fmt.Errorf("offset %d is inside the frame at %d", before, offset)
			}
			data, err := decodeFrame(stored[bound.start:bound.start+bound.length], format, decoder)
			if err != nil {
				return ReadBackResult{}, fmt.Errorf("frame at %d: %w", offset, err)
			}
			frames = append(frames, Frame{Offset: offset, StoredBytes: bound.length, Data: data})
			decodedBytes += int64(len(data))
			if decodedBytes >= minBytes {
				start = index == 0 && frame == 0
				break segments
			}
		}
	}
	for left, right := 0, len(frames)-1; left < right; left, right = left+1, right-1 {
		frames[left], frames[right] = frames[right], frames[left]
	}
	metrics.Total = contentDuration + time.Since(startedAt)
	return ReadBackResult{
		Frames:        frames,
		Start:         start,
		ResumeToken:   ResumeToken{raw: content.ResumeToken},
		Closed:        content.Closed,
		TotalBytes:    content.TotalBytes,
		RetainApplied: content.RetainApplied,
		DroppedBytes:  content.DroppedBytes,
		Metrics:       metrics,
	}, nil
}

// visibleSegments lists the Segments of a snapshot in tape order from each
// part's offset and segment_bytes.
func visibleSegments(parts []contentPart, targets []segmentTarget) ([]visibleSegment, error) {
	var segments []visibleSegment
	for index, part := range parts {
		if len(part.SegmentBytes) == 0 {
			return nil, fmt.Errorf("content part at %d lists no segment_bytes", part.Offset)
		}
		var partStart int64
		for _, storedBytes := range part.SegmentBytes {
			if storedBytes <= 0 {
				return nil, fmt.Errorf("content part at %d lists invalid segment bytes: %d", part.Offset, storedBytes)
			}
			segments = append(segments, visibleSegment{
				offset:      part.Offset + partStart,
				storedBytes: storedBytes,
				target:      targets[index],
				partStart:   partStart,
				wholePart:   len(part.SegmentBytes) == 1,
			})
			partStart += storedBytes
		}
		if partStart != part.ByteCount {
			return nil, fmt.Errorf("content part at %d: segment_bytes sum to %d, byte_count is %d", part.Offset, partStart, part.ByteCount)
		}
	}
	return segments, nil
}

// downloadVisibleSegment downloads one Segment's stored bytes, with a Range
// request when its part serves other Segments too.
func (c *Client) downloadVisibleSegment(ctx context.Context, segment visibleSegment) ([]byte, error) {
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

type frameBound struct {
	start  int64
	length int64
}

// frameBounds splits a Segment's stored bytes into frames. A framed-zstd
// Segment is a run of length-prefixed chunks, found by hopping their 4-byte
// headers without decoding; an identity Segment is one frame.
func frameBounds(stored []byte, format payloadFormat) ([]frameBound, error) {
	if format == payloadFormatIdentity {
		return []frameBound{{start: 0, length: int64(len(stored))}}, nil
	}
	var bounds []frameBound
	for start := int64(0); start < int64(len(stored)); {
		if int64(len(stored))-start < framedZstdHeaderSize {
			return nil, fmt.Errorf("invalid framed-zstd segment: truncated header")
		}
		compressedLen := int64(binary.BigEndian.Uint32(stored[start : start+framedZstdHeaderSize]))
		length := framedZstdHeaderSize + compressedLen
		if compressedLen <= 0 || start+length > int64(len(stored)) {
			return nil, fmt.Errorf("invalid framed-zstd segment: invalid compressed length %d", compressedLen)
		}
		bounds = append(bounds, frameBound{start: start, length: length})
		start += length
	}
	return bounds, nil
}

// decodeFrame decodes one frame's stored bytes.
func decodeFrame(stored []byte, format payloadFormat, decoder zstdDecoder) ([]byte, error) {
	if format == payloadFormatIdentity {
		return stored, nil
	}
	return decoder.DecodeAll(stored[framedZstdHeaderSize:], nil)
}
