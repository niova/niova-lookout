package monitor

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/00pauln00/niova-lookout/pkg/monitor/applications"
	"github.com/00pauln00/niova-lookout/pkg/xlog"
)

// complete runs Complete() for a query op that has text as its output.
func complete(t *testing.T, ep *NcsiEP, op applications.EPcmdType,
	text string) error {
	t.Helper()
	c := &epCommand{ep: ep, id: uuid.New(), op: op}
	ep.pendingCmds = map[uuid.UUID]*epCommand{c.id: c}
	if err := os.MkdirAll(filepath.Dir(c.getOutFnam()), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.getOutFnam(), []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return ep.Complete(c.id, nil)
}

func TestCompleteLargeOutput(t *testing.T) {
	level := "panic"
	xlog.InitXlog("", &level)
	ep := &NcsiEP{App: &applications.Nisd{}, State: EPstateRunning,
		lh: &LookoutHandler{CTLPath: t.TempDir()}}

	op := applications.NISDChunkOp
	doc := `{"nisd_root_entry":[{}],"nisd_chunks":[{"number":7}]}`
	pad := strings.Repeat(" ", 5<<20) // more than the old limit of 4 MiB
	if err := complete(t, ep, op, pad+doc); err != nil {
		t.Fatal(err)
	}
	if c := ep.EPInfo.NISDChunk; len(c) != 1 || c[0].Number != 7 {
		t.Fatalf("chunks: %+v", c)
	}

	if err := complete(t, ep, op, doc[:40]); err == nil {
		t.Fatal("no error for a cut file")
	}

	pad = strings.Repeat(" ", maxOutFileSize)
	if err := complete(t, ep, op, pad+doc); !errors.Is(err, syscall.E2BIG) {
		t.Fatalf("got %v, want E2BIG", err)
	}
}

func TestChunkQueryIsSeparate(t *testing.T) {
	level := "panic"
	xlog.InitXlog("", &level)
	n := &applications.Nisd{}
	ep := &NcsiEP{App: n, State: EPstateRunning,
		lh: &LookoutHandler{CTLPath: t.TempDir()}}

	run := func(op applications.EPcmdType, text string) error {
		return complete(t, ep, op, text)
	}
	if err := run(applications.NISDChunkOp,
		`{"nisd_chunks":[{"number":1},{"number":2}]}`); err != nil {
		t.Fatal(err)
	}
	// The base output has no chunks, and must keep the ones from before
	if err := run(applications.NISDInfoOp,
		`{"nisd_root_entry":[{}]}`); err != nil {
		t.Fatal(err)
	}
	if c := ep.EPInfo.NISDChunk; len(c) != 2 {
		t.Fatalf("chunks: %+v", c)
	}

	// A cut file keeps its good part, and the endpoint stays up
	if err := run(applications.NISDChunkOp,
		`{"nisd_chunks":[{"number":7},{"num`); err == nil {
		t.Fatal("no error for a cut file")
	}
	if c := ep.EPInfo.NISDChunk; len(c) != 1 || c[0].Number != 7 ||
		ep.State != EPstateRunning {
		t.Fatalf("chunks: %+v, state %v", c, ep.State)
	}
}

// queries counts the commands in the input directory of ep, by section.
func queries(t *testing.T, ep *NcsiEP) (base, chunk int) {
	t.Helper()
	files, _ := filepath.Glob(ep.Xpath(EP_PATH_INPUT) + LookoutPrefixStr + "*")
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) >= 256 {
			t.Errorf("nisd takes less than 256 bytes, got %d: %s", len(b), b)
		}
		if strings.Contains(string(b), "nisd_chunks") {
			chunk++
		} else {
			base++
		}
	}
	return base, chunk
}

func TestBaseQueryStartsChunkQuery(t *testing.T) {
	level := "panic"
	xlog.InitXlog("", &level)
	defer func(d time.Duration) { applications.ChunkInterval = d }(
		applications.ChunkInterval)
	applications.ChunkInterval = time.Hour * 24 * 365 * 100

	ep := &NcsiEP{App: &applications.Nisd{}, State: EPstateRunning,
		pendingCmds: map[uuid.UUID]*epCommand{},
		lh:          &LookoutHandler{CTLPath: t.TempDir()}}
	if err := os.MkdirAll(ep.Xpath(EP_PATH_INPUT), 0o755); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := ep.queryApp(); err != nil {
			t.Fatal(err)
		}
		if err := complete(t, ep, applications.NISDInfoOp,
			`{"nisd_root_entry":[{}]}`); err != nil {
			t.Fatal(err)
		}
	}
	if base, chunk := queries(t, ep); base != 3 || chunk != 1 {
		t.Fatalf("%d base and %d chunk queries, want 3 and 1", base, chunk)
	}
}

func TestChunksDueOncePerInterval(t *testing.T) {
	// Polls 20 s apart, each up to 200 ms late
	start := time.Unix(1_800_000_000, 0)
	count := func(interval time.Duration) (due int) {
		var last time.Time
		for i := 0; i < 90; i++ {
			jitter := time.Duration(i*7%11) * 20 * time.Millisecond
			now := start.Add(time.Second +
				time.Duration(i)*20*time.Second + jitter)
			if chunksDue(last, now, interval) {
				due, last = due+1, now
			}
		}
		return due
	}
	if got := count(time.Minute); got != 30 {
		t.Errorf("%d queries in 30 minutes, want 30", got)
	}
	if got := count(0); got != 90 {
		t.Errorf("interval 0: %d queries for 90 polls", got)
	}
}
