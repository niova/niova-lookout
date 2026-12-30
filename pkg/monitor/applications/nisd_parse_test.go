package applications

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/00pauln00/niova-lookout/pkg/xlog"
)

func testNisd(chunks ...NISDChunkInfo) *Nisd {
	level := "fatal"
	xlog.InitXlog("", &level)
	n := &Nisd{}
	n.SetCtlIfOut(CtlIfOut{NISDRootEntry: []NISDRoot{{AltName: "disk-0"}}})
	n.SetChunks(chunks)
	return n
}

type writer func(map[string]string, http.ResponseWriter, *http.Request)

func scrape(ctx context.Context, f writer) string {
	w := httptest.NewRecorder()
	f(map[string]string{"NODE_NAME": "host-1"}, w,
		httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx))
	return w.Body.String()
}

// series returns the samples of the chunk num, by metric name.
func series(t *testing.T, text, num string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, l := range strings.Split(text, "\n") {
		if strings.HasPrefix(l, "#") ||
			!strings.Contains(l, `CHUNK_NUM="`+num+`"`) {
			continue
		}
		name, rest, _ := strings.Cut(l, "{")
		labels, value, _ := strings.Cut(rest, "} ")
		for _, want := range []string{`VDEV_UUID="v1"`, `TYPE="NISD"`,
			`ALT_NAME="disk-0"`, `NODE_NAME="host-1"`, `NISD_UUID="`} {
			if !strings.Contains(labels, want) {
				t.Errorf("%s has no label %s", l, want)
			}
		}
		if _, dup := out[name]; dup {
			t.Errorf("%s is there twice", name)
		}
		out[name] = value
	}
	return out
}

// A chunk as nisd writes it, with a different value for each key.
const chunkJSON = `{"nisd_chunks":[{"vdev-uuid":"v1","number":3,
"num-data-pblks":1,"num-meta-pblks":2,"num-mcib-pblks":99,
"num-reserved-meta-pblks":4,"vblks-read":5,"vblks-written":18446744073,
"metablock-seqno":7,"s3-sync-seqno":-1,"s3-sync-state":"idle",
"merge-info":{"shallow-cnt":9,"full-cnt":10,"full-completed-cnt":11,
"pblks-reclaimed":12},"defrag-info":{"status":"idle","pblks-reclaimed":13},
"space-usage":{"seqno":0,"trimmed-vblks":14,"dpblks":15,
"pct-of-dpblks":{"stranded":16.25,"fragmented":0.5}}},
{"vdev-uuid":"v1","number":4,"space-usage":{"seqno":-1,"trimmed-vblks":0,
"dpblks":0,"pct-of-dpblks":{"stranded":0.0,"fragmented":0.0}}},
{"vdev-uuid":"v1","number":5}]}`

func TestWriteChunks(t *testing.T) {
	info, err := DecodeCtlIfOut(strings.NewReader(chunkJSON), 0)
	if err != nil {
		t.Fatal(err)
	}
	n := testNisd(info.NISDChunk...)
	text := scrape(context.Background(), n.WriteChunks)

	want := map[string]string{
		"nisd_chunk_num_data_pblks":           "1",
		"nisd_chunk_num_meta_pblks":           "2",
		"nisd_chunk_num_reserved_meta_pblks":  "4",
		"nisd_chunk_vblks_read":               "5",
		"nisd_chunk_vblks_written":            "18446744073",
		"nisd_chunk_metablock_seqno":          "7",
		"nisd_chunk_s3_sync_seqno":            "-1",
		"nisd_chunk_merge_shallow_cnt":        "9",
		"nisd_chunk_merge_full_cnt":           "10",
		"nisd_chunk_merge_full_completed_cnt": "11",
		"nisd_chunk_pblks_reclaimed_mb_merge": "12",
		"nisd_chunk_pblks_reclaimed_defrag":   "13",
		"nisd_chunk_space_trimmed_vblks":      "14",
		"nisd_chunk_space_dpblks":             "15",
		"nisd_chunk_space_stranded_pct":       "16.25",
		"nisd_chunk_space_fragmented_pct":     "0.5",
	}
	got := series(t, text, "3")
	if len(got) != len(want) {
		t.Errorf("%d metrics, want %d", len(got), len(want))
	}
	for name, v := range want {
		if got[name] != v {
			t.Errorf("%s is %q, want %s", name, got[name], v)
		}
	}

	// No space usage result yet, and a nisd that does not have the object
	for _, num := range []string{"4", "5"} {
		got := series(t, text, num)
		if len(got) != 12 || strings.Contains(
			strings.Join(keys(got), " "), "space") {
			t.Errorf("chunk %s: %v", num, got)
		}
	}

	if s := scrape(context.Background(), n.Parse); !strings.Contains(s,
		"nisd_mim_fetched") || strings.Contains(s, "CHUNK_NUM") {
		t.Error("/metrics must have the NISD and no single chunks")
	}
}

func keys(m map[string]string) (out []string) {
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestWriteChunksSkipsOldData(t *testing.T) {
	n := testNisd(NISDChunkInfo{VdevUUID: "v1"})
	for age, want := range map[time.Duration]bool{
		2 * time.Minute: true, 4 * time.Minute: false} {
		n.chunksAt = time.Now().Add(-age)
		got := scrape(context.Background(), n.WriteChunks) != ""
		if got != want {
			t.Errorf("age %v: chunks are written: %v", age, got)
		}
	}
}

func TestWriteChunksStopsWhenClientLeaves(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n := testNisd(NISDChunkInfo{VdevUUID: "v1"})
	if s := scrape(ctx, n.WriteChunks); s != "" {
		t.Fatalf("written after the client left: %s", s)
	}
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

func TestWriteChunksStreams(t *testing.T) {
	var chunks []NISDChunkInfo
	for i := 0; i < 1000; i++ {
		chunks = append(chunks, NISDChunkInfo{VdevUUID: "v" +
			strconv.Itoa(i%7), Number: uint64(i)})
	}
	w := &writeSizes{ResponseRecorder: httptest.NewRecorder()}
	testNisd(chunks...).WriteChunks(map[string]string{}, w,
		httptest.NewRequest(http.MethodGet, "/", nil))
	if w.largest > 1<<17 || w.Body.Len() < 1<<20 {
		t.Fatalf("largest write is %d of %d bytes", w.largest, w.Body.Len())
	}
}

func TestParseInterval(t *testing.T) {
	for s, want := range map[string]time.Duration{"": time.Minute,
		"5m": 5 * time.Minute, "0": 0, "60": time.Minute,
		"-1s": time.Minute} {
		if got := parseInterval(s, time.Minute); got != want {
			t.Errorf("%q gives %v, want %v", s, got, want)
		}
	}
}
