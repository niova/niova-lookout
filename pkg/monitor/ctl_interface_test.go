package monitor

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/google/uuid"

	"github.com/00pauln00/niova-lookout/pkg/monitor/applications"
	"github.com/00pauln00/niova-lookout/pkg/xlog"
)

// complete runs Complete() for a query that has text as its output.
func complete(t *testing.T, ep *NcsiEP, text string) error {
	t.Helper()
	c := &epCommand{ep: ep, id: uuid.New(), op: applications.NISDInfoOp}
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

	doc := `{"nisd_root_entry":[{}],"nisd_chunks":[{"number":7}]}`
	pad := strings.Repeat(" ", 5<<20) // more than the old limit of 4 MiB
	if err := complete(t, ep, pad+doc); err != nil {
		t.Fatal(err)
	}
	if c := ep.EPInfo.NISDChunk; len(c) != 1 || c[0].Number != 7 {
		t.Fatalf("chunks: %+v", c)
	}

	if err := complete(t, ep, doc[:40]); err == nil {
		t.Fatal("no error for a cut file")
	}

	pad = strings.Repeat(" ", maxOutFileSize)
	if err := complete(t, ep, pad+doc); !errors.Is(err, syscall.E2BIG) {
		t.Fatalf("got %v, want E2BIG", err)
	}
}
