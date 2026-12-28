package monitor

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"

	"github.com/00pauln00/niova-lookout/pkg/monitor/applications"
	"github.com/00pauln00/niova-lookout/pkg/xlog"
)

func loadChunkFile(t *testing.T, ep *NcsiEP, text string) error {
	c := epCommand{ep: ep, id: uuid.New(), op: applications.NISDChunkOp}
	if err := os.MkdirAll(filepath.Dir(c.getOutFnam()), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.getOutFnam(), []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return c.loadChunks()
}

func TestLoadChunks(t *testing.T) {
	level := "fatal"
	xlog.InitXlog("", &level)
	n := &applications.Nisd{}
	ep := &NcsiEP{App: n, State: EPstateRunning,
		lh: &LookoutHandler{CTLPath: t.TempDir()}}

	for _, num := range []uint64{1, 2} {
		text := `{"nisd_chunks":[{"number":` + string(rune('0'+num)) + `}]}`
		if err := loadChunkFile(t, ep, text); err != nil {
			t.Fatal(err)
		}
		// Two slices would keep the previous poll in memory
		v0, app := ep.EPInfo.NISDChunk, n.GetCtlIfOut().NISDChunk
		if len(v0) != 1 || v0[0].Number != num || &v0[0] != &app[0] {
			t.Fatalf("/v0 has %v, the application has %v", v0, app)
		}
	}
	// A cut file keeps its good part, and the endpoint stays up
	err := loadChunkFile(t, ep, `{"nisd_chunks":[{"number":7},{"num`)
	if err == nil || n.NumChunks() != 1 || ep.State != EPstateRunning {
		t.Fatalf("err=%v chunks=%d state=%v", err, n.NumChunks(), ep.State)
	}
}
