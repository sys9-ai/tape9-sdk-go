package tape9

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// rangeTape serves a tape whose retention dropped positions 6 to 10: a head
// part holding "abcdef" at 0, and a tail part merging the segments "klmno" at
// 10 and "pqrs" at 15. It records each part request with its Range header.
func rangeTape(t *testing.T) (*httptest.Server, *[]string) {
	t.Helper()
	head := encodeFramedZstdSegment(t, [][]byte{[]byte("abc"), []byte("def")})
	tailFirst := encodeFramedZstdSegment(t, [][]byte{[]byte("klm"), []byte("no")})
	tailSecond := encodeFramedZstdSegment(t, [][]byte{[]byte("pqrs")})
	tail := append(append([]byte{}, tailFirst...), tailSecond...)
	headPosition, tailPosition := int64(0), int64(10)

	var mu sync.Mutex
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/spaces/space/tapes/tape/content":
			if err := json.NewEncoder(w).Encode(contentResponse{
				ResumeToken:   "resume-1",
				PayloadFormat: string(payloadFormatFramedZstdV1),
				RetainApplied: true,
				DroppedBytes:  7,
				Parts: []contentPart{
					{
						ByteCount: int64(len(head)),
						Position:  &headPosition,
						Segments:  []contentSegment{{StoredBytes: int64(len(head)), LogicalBytes: 6}},
						URL:       "content-part?part_token=head",
					},
					{
						ByteCount: int64(len(tail)),
						Position:  &tailPosition,
						Segments: []contentSegment{
							{StoredBytes: int64(len(tailFirst)), LogicalBytes: 5},
							{StoredBytes: int64(len(tailSecond)), LogicalBytes: 4},
						},
						URL: "content-part?part_token=tail",
					},
				},
			}); err != nil {
				t.Errorf("encode content: %v", err)
			}
		case "/v1/spaces/space/tapes/tape/content-part":
			token := r.URL.Query().Get("part_token")
			mu.Lock()
			requests = append(requests, strings.TrimSpace(token+" "+r.Header.Get("Range")))
			mu.Unlock()
			part := map[string][]byte{"head": head, "tail": tail}[token]
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(part))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server, &requests
}

func TestClientReadRangeReadsAcrossRetainedGap(t *testing.T) {
	server, requests := rangeTape(t)
	client, err := New(server.URL)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	result, err := client.ReadRange(context.Background(), "space", "tape", 4, 12)
	if err != nil {
		t.Fatalf("read range: %v", err)
	}
	want := []Piece{{Position: 4, Data: []byte("ef")}, {Position: 10, Data: []byte("kl")}}
	if !reflect.DeepEqual(result.Pieces, want) {
		t.Fatalf("pieces = %+v, want %+v", result.Pieces, want)
	}
	if result.First != 0 || result.End != 19 || !result.RetainApplied || result.ResumeToken.String() != "" {
		t.Fatalf("result = first %d, end %d, retained %v, token %q", result.First, result.End, result.RetainApplied, result.ResumeToken.String())
	}
	if got := *requests; len(got) != 2 || got[0] != "head" || !strings.HasPrefix(got[1], "tail bytes=0-") {
		t.Fatalf("requests = %q, want the head part and the tail's first segment", got)
	}
}

func TestClientReadRangeJoinsSegmentsOfOnePart(t *testing.T) {
	server, requests := rangeTape(t)
	client, err := New(server.URL)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	result, err := client.ReadRange(context.Background(), "space", "tape", 13, 17)
	if err != nil {
		t.Fatalf("read range: %v", err)
	}
	want := []Piece{{Position: 13, Data: []byte("nopq")}}
	if !reflect.DeepEqual(result.Pieces, want) {
		t.Fatalf("pieces = %+v, want %+v", result.Pieces, want)
	}
	if got := len(*requests); got != 2 {
		t.Fatalf("requests = %q, want one per tail segment", *requests)
	}
}

func TestClientReadTailReadsOnlyTheLastSegment(t *testing.T) {
	server, requests := rangeTape(t)
	client, err := New(server.URL)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	result, err := client.ReadTail(context.Background(), "space", "tape", 3, false)
	if err != nil {
		t.Fatalf("read tail: %v", err)
	}
	want := []Piece{{Position: 16, Data: []byte("qrs")}}
	if !reflect.DeepEqual(result.Pieces, want) {
		t.Fatalf("pieces = %+v, want %+v", result.Pieces, want)
	}
	if result.ResumeToken.String() != "resume-1" {
		t.Fatalf("resume token = %q, want resume-1", result.ResumeToken.String())
	}
	if got := len(*requests); got != 1 || !strings.HasPrefix((*requests)[0], "tail bytes=") {
		t.Fatalf("requests = %q, want one ranged tail request", *requests)
	}
}

func TestClientReadTailOfWholeTape(t *testing.T) {
	server, _ := rangeTape(t)
	client, err := New(server.URL)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	result, err := client.ReadTail(context.Background(), "space", "tape", 100, false)
	if err != nil {
		t.Fatalf("read tail: %v", err)
	}
	want := []Piece{{Position: 0, Data: []byte("abcdef")}, {Position: 10, Data: []byte("klmnopqrs")}}
	if !reflect.DeepEqual(result.Pieces, want) {
		t.Fatalf("pieces = %+v, want %+v", result.Pieces, want)
	}
}

func TestClientReadRangeRejectsTapeWithoutPositions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(contentResponse{
			ResumeToken:   "resume-1",
			PayloadFormat: string(payloadFormatIdentity),
			Parts:         []contentPart{{ByteCount: 3, URL: "content-part?part_token=head"}},
		})
	}))
	defer server.Close()
	client, err := New(server.URL)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	if _, err := client.ReadRange(context.Background(), "space", "tape", 0, 3); err == nil || !strings.Contains(err.Error(), "positions") {
		t.Fatalf("read range error = %v, want missing positions", err)
	}
}
