package applications

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/00pauln00/niova-lookout/pkg/xlog"
)

func testNisd(chunks int) *Nisd {
	level := "fatal"
	xlog.InitXlog("", &level)
	n := &Nisd{}
	n.EPInfo.NISDRootEntry = []NISDRoot{{AltName: "disk-0"}}
	for i := 0; i < chunks; i++ {
		n.EPInfo.NISDChunk = append(n.EPInfo.NISDChunk,
			NISDChunkInfo{VdevUUID: "v", Number: uint64(i)})
	}
	return n
}

// writeSizes records the largest write that reaches the client.
type writeSizes struct {
	*httptest.ResponseRecorder
	largest int
}

func (w *writeSizes) Write(p []byte) (int, error) {
	w.largest = max(w.largest, len(p))
	return w.ResponseRecorder.Write(p)
}

func TestParseStreams(t *testing.T) {
	w := &writeSizes{ResponseRecorder: httptest.NewRecorder()}
	testNisd(200).Parse(map[string]string{}, w,
		httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if w.largest > 1<<17 || w.Body.Len() < 1<<20 {
		t.Fatalf("largest write is %d of %d bytes", w.largest, w.Body.Len())
	}
	for _, num := range []string{"0", "199"} {
		if !strings.Contains(w.Body.String(), `CHUNK_NUM="`+num+`"`) {
			t.Errorf("chunk %s is missing", num)
		}
	}
}

func TestParseStopsWhenClientLeaves(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := httptest.NewRecorder()
	testNisd(200).Parse(map[string]string{}, w,
		httptest.NewRequest(http.MethodGet, "/metrics", nil).WithContext(ctx))
	if strings.Contains(w.Body.String(), "CHUNK_NUM") {
		t.Fatal("chunks are written after the client left")
	}
}
