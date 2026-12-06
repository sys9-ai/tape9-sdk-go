package tape9

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestClientReadsFramesBackwardsAcrossRetention(t *testing.T) {
	head := encodeFramedZstdSegment(t, [][]byte{[]byte("a\n"), []byte("b\n")})
	tailFirst := encodeFramedZstdSegment(t, [][]byte{[]byte("c\n")})
	tailSecond := encodeFramedZstdSegment(t, [][]byte{[]byte("d\n"), []byte("e\n")})
	tail := append(append([]byte(nil), tailFirst...), tailSecond...)
	// Retention hid 100 stored bytes between the head and the tail.
	tailOffset := int64(len(head)) + 100
	var downloads []string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/spaces/space/tapes/tape/content":
			if err := json.NewEncoder(w).Encode(contentResponse{
				ResumeToken:   "resume-1",
				PayloadFormat: string(payloadFormatFramedZstdV1),
				RetainApplied: true,
				DroppedBytes:  100,
				Parts: []contentPart{
					{Offset: 0, ByteCount: int64(len(head)), SegmentBytes: []int64{int64(len(head))}, URL: "content-part?part_token=head"},
					{Offset: tailOffset, ByteCount: int64(len(tail)), SegmentBytes: []int64{int64(len(tailFirst)), int64(len(tailSecond))}, URL: "content-part?part_token=tail"},
				},
			}); err != nil {
				t.Fatalf("encode content: %v", err)
			}
		case "/v1/spaces/space/tapes/tape/content-part":
			part := map[string][]byte{"head": head, "tail": tail}[r.URL.Query().Get("part_token")]
			downloads = append(downloads, r.URL.Query().Get("part_token")+" "+r.Header.Get("Range"))
			if raw := r.Header.Get("Range"); raw != "" {
				var first, last int
				if _, err := fmt.Sscanf(strings.TrimPrefix(raw, "bytes="), "%d-%d", &first, &last); err != nil {
					t.Fatalf("parse range %q: %v", raw, err)
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(part[first : last+1])
				return
			}
			_, _ = w.Write(part)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := New(server.URL)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	ctx := context.Background()

	latest, err := client.ReadLatest(ctx, "space", "tape", 3, false)
	if err != nil {
		t.Fatalf("read latest: %v", err)
	}
	if got := frameText(latest.Frames); got != "d\ne\n" || latest.Start || latest.ResumeToken.String() != "resume-1" {
		t.Fatalf("latest = %q start=%v token=%q", got, latest.Start, latest.ResumeToken.String())
	}
	if want := fmt.Sprintf("tail bytes=%d-%d", len(tailFirst), len(tail)-1); len(downloads) != 1 || downloads[0] != want {
		t.Fatalf("latest downloads = %q, want only %q", downloads, want)
	}

	previous, err := client.ReadBefore(ctx, "space", "tape", latest.Frames[0].Offset, 1)
	if err != nil {
		t.Fatalf("read before d: %v", err)
	}
	if got := frameText(previous.Frames); got != "c\n" || previous.Start || previous.Frames[0].Offset != tailOffset {
		t.Fatalf("before d = %q start=%v offset=%d", got, previous.Start, previous.Frames[0].Offset)
	}

	first, err := client.ReadBefore(ctx, "space", "tape", tailOffset, 100)
	if err != nil {
		t.Fatalf("read before the gap: %v", err)
	}
	if got := frameText(first.Frames); got != "a\nb\n" || !first.Start || first.Frames[0].Offset != 0 {
		t.Fatalf("before the gap = %q start=%v", got, first.Start)
	}

	if _, err := client.ReadBefore(ctx, "space", "tape", tailOffset+1, 1); err == nil || !strings.Contains(err.Error(), "inside the frame") {
		t.Fatalf("read inside a frame: err = %v", err)
	}
}

func frameText(frames []Frame) string {
	var text strings.Builder
	for _, frame := range frames {
		text.Write(frame.Data)
	}
	return text.String()
}
