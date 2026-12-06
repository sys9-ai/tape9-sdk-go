package tape9

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

// rangePartReply is a fake content-part response: its body and, for a
// partial part, its Tape9-Logical-Start.
type rangePartReply struct {
	logicalStart string
	body         []byte
}

// rangeServer serves listing for every content request, recording its query,
// and each part by its part_token.
func rangeServer(t *testing.T, listing contentResponse, parts map[string]rangePartReply) (*Client, *[]string) {
	t.Helper()
	var queries []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/spaces/space/tapes/tape/content":
			queries = append(queries, r.URL.RawQuery)
			_ = json.NewEncoder(w).Encode(listing)
		case "/v1/spaces/space/tapes/tape/content-part":
			reply, ok := parts[r.URL.Query().Get("part_token")]
			if !ok {
				t.Errorf("unexpected part_token %q", r.URL.Query().Get("part_token"))
				http.NotFound(w, r)
				return
			}
			if reply.logicalStart != "" {
				w.Header().Set(logicalStartHeader, reply.logicalStart)
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(reply.body)))
			_, _ = w.Write(reply.body)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	client, err := New(server.URL)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client, &queries
}

func offset(v int64) *int64 { return &v }

func TestClientReadRangeWritesExactlyTheRangeAcrossTheHiddenRun(t *testing.T) {
	// The head holds "abc" "def" at 0-6, retention hid 6-10, and the tail
	// holds "klm" at 10-13 and "nop" at 13-16 in the next Segment. Reading
	// 4-15 gets the head's last record whole, the first tail Segment, and the
	// last tail Segment's only record.
	middle := encodeFramedZstdSegment(t, [][]byte{[]byte("klm")})
	client, queries := rangeServer(t, contentResponse{
		PayloadFormat: string(payloadFormatFramedZstdV1),
		LogicalEnd:    offset(16), LogicalHidden: &Span{From: 6, To: 10},
		Parts: []contentPart{
			{Partial: true, LogicalStart: offset(4), LogicalBytes: offset(2), URL: "content-part?part_token=head"},
			{ByteCount: int64(len(middle)), LogicalStart: offset(10), LogicalBytes: offset(3), URL: "content-part?part_token=middle"},
			{Partial: true, LogicalStart: offset(13), LogicalBytes: offset(2), URL: "content-part?part_token=tail"},
		},
	}, map[string]rangePartReply{
		"head":   {"3", encodeFramedZstdSegment(t, [][]byte{[]byte("def")})},
		"middle": {"", middle},
		"tail":   {"13", encodeFramedZstdSegment(t, [][]byte{[]byte("nop")})},
	})

	var out bytes.Buffer
	result, err := client.ReadRange(context.Background(), "space", "tape", 4, 15, &out)
	if err != nil {
		t.Fatalf("read range: %v", err)
	}
	if got, want := (*queries)[0], "logical_from=4&logical_to=15"; got != want {
		t.Fatalf("query = %q, want %q", got, want)
	}
	if got, want := out.String(), "efklmno"; got != want {
		t.Fatalf("bytes = %q, want %q", got, want)
	}
	if result.End != 16 || result.Hidden != (Span{From: 6, To: 10}) || !result.ResumeToken.IsZero() {
		t.Fatalf("result = %+v, want end 16, hidden 6-10 and no resume token", result)
	}
}

func TestClientReadRangeThroughTheEndReturnsTheResumeToken(t *testing.T) {
	client, queries := rangeServer(t, contentResponse{
		ResumeToken: "resume-1", PayloadFormat: string(payloadFormatIdentity), LogicalEnd: offset(19),
		Parts: []contentPart{{ByteCount: 3, LogicalStart: offset(16), LogicalBytes: offset(3), URL: "content-part?part_token=tail"}},
	}, map[string]rangePartReply{"tail": {"", []byte("qrs")}})

	var out bytes.Buffer
	result, err := client.ReadRange(context.Background(), "space", "tape", 16, End, &out)
	if err != nil {
		t.Fatalf("read range: %v", err)
	}
	if got, want := (*queries)[0], "logical_from=16"; got != want {
		t.Fatalf("query = %q, want %q", got, want)
	}
	if out.String() != "qrs" || result.End != 19 || result.ResumeToken.String() != "resume-1" {
		t.Fatalf("read %q with end %d and token %q, want \"qrs\", 19 and resume-1", out.String(), result.End, result.ResumeToken.String())
	}
}

func TestClientReadRangeRejectsAServerThatIgnoresTheRange(t *testing.T) {
	client, _ := rangeServer(t, contentResponse{
		ResumeToken: "resume-1", PayloadFormat: string(payloadFormatIdentity),
		Parts: []contentPart{{ByteCount: 3, URL: "content-part?part_token=whole"}},
	}, map[string]rangePartReply{"whole": {"", []byte("abc")}})

	var out bytes.Buffer
	_, err := client.ReadRange(context.Background(), "space", "tape", 1, 2, &out)
	if err == nil || !strings.Contains(err.Error(), "does not support ranged reads") {
		t.Fatalf("err = %v, want an unsupported ranged read", err)
	}
	if out.Len() != 0 {
		t.Fatalf("wrote %q, want nothing", out.String())
	}
}

func TestClientReadRangeRejectsAPartThatDoesNotCoverItsWindow(t *testing.T) {
	// The part's records start at 3 and decode to "def" (3-6), short of the
	// listed window 4-8.
	client, _ := rangeServer(t, contentResponse{
		PayloadFormat: string(payloadFormatFramedZstdV1), LogicalEnd: offset(20),
		Parts: []contentPart{{Partial: true, LogicalStart: offset(4), LogicalBytes: offset(4), URL: "content-part?part_token=head"}},
	}, map[string]rangePartReply{"head": {"3", encodeFramedZstdSegment(t, [][]byte{[]byte("def")})}})

	var out bytes.Buffer
	_, err := client.ReadRange(context.Background(), "space", "tape", 4, 8, &out)
	if err == nil || !strings.Contains(err.Error(), "not covering 4-8") {
		t.Fatalf("err = %v, want a part not covering its window", err)
	}
}

func TestClientReadReportsTheSnapshotOffsets(t *testing.T) {
	client, _ := rangeServer(t, contentResponse{
		ResumeToken: "resume-1", PayloadFormat: string(payloadFormatIdentity),
		LogicalEnd: offset(13), LogicalHidden: &Span{From: 0, To: 10},
		Parts: []contentPart{{ByteCount: 3, LogicalStart: offset(10), LogicalBytes: offset(3), URL: "content-part?part_token=tail"}},
	}, map[string]rangePartReply{"tail": {"", []byte("klm")}})

	var out bytes.Buffer
	result, err := client.Read(context.Background(), "space", "tape", &out)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if out.String() != "klm" || result.End != 13 || result.Hidden != (Span{From: 0, To: 10}) || result.ResumeToken.String() != "resume-1" {
		t.Fatalf("read %q with %+v, want \"klm\", end 13, hidden 0-10 and resume-1", out.String(), result)
	}
}
