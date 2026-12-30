package applications

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unsafe"
)

func chunkDoc(chunks int) string {
	var c []string
	for i := 0; i < chunks; i++ {
		c = append(c, fmt.Sprintf(`{"number":%d,"vdev-uuid":"v%d",`+
			`"vblks-read":%d,"s3-sync-state":"idle","unknown":[1,{"a":2}],`+
			`"merge-info":{"full-status":"idle","shallow-status":"queued"}}`,
			i, i%2, i*7))
	}
	return `{"nisd_root_entry":[{"alt-name":"disk-0"}],"other":{"x":null},` +
		`"nisd_chunks":[` + strings.Join(c, ",") + `],` +
		`"tasks":[{"type":"t","exec-cnt":3}]}`
}

func TestDecodeMatchesUnmarshal(t *testing.T) {
	for _, n := range []int{0, 1, 300} {
		var want CtlIfOut
		if err := json.Unmarshal([]byte(chunkDoc(n)), &want); err != nil {
			t.Fatal(err)
		}
		got, err := DecodeCtlIfOut(strings.NewReader(chunkDoc(n)), 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.NISDChunk) != n || !reflect.DeepEqual(got, want) {
			t.Fatalf("n=%d: got %+v, want %+v", n, got, want)
		}
	}
}

func TestDecodeSharesStrings(t *testing.T) {
	out, err := DecodeCtlIfOut(strings.NewReader(chunkDoc(4)), 4)
	if err != nil {
		t.Fatal(err)
	}
	a, b := out.NISDChunk[0].VdevUUID, out.NISDChunk[2].VdevUUID
	if a != b || unsafe.StringData(a) != unsafe.StringData(b) {
		t.Fatalf("%q and %q use different memory", a, b)
	}
}

func TestDecodeRejectsCutFile(t *testing.T) {
	doc := chunkDoc(3)
	for _, at := range []int{0, 1, len(doc) / 2, len(doc) - 1} {
		if _, err := DecodeCtlIfOut(strings.NewReader(doc[:at]), 0); err == nil {
			t.Errorf("no error for a file cut at %d", at)
		}
	}
}
