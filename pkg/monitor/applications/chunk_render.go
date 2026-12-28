package applications

import (
	"bufio"
	"reflect"
	"sort"
	"strconv"
	"sync"
)

type chunkField struct {
	metric, typ string
	index       []int
}

// chunkFields lists the exported metrics of a chunk from its struct tags.
var chunkFields = sync.OnceValue(func() []chunkField {
	var out []chunkField
	var walk func(t reflect.Type, at []int)
	walk = func(t reflect.Type, at []int) {
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			idx := append(append([]int{}, at...), i)
			if f.Type.Kind() == reflect.Struct {
				walk(f.Type, idx)
			} else if f.Tag.Get("type") != "" {
				out = append(out, chunkField{f.Tag.Get("metric"),
					f.Tag.Get("type"), idx})
			}
		}
	}
	walk(reflect.TypeOf(NISDChunkInfo{}), nil)
	return out
})

// writeChunkSeries writes one series per chunk and metric. It writes each
// metric as one group, with its HELP and TYPE lines once.
func writeChunkSeries(w *bufio.Writer, chunks []NISDChunkInfo, labels string) {
	ls := make([]string, len(chunks))
	for i := range chunks {
		ls[i] = "{" + labels + `,VDEV_UUID="` + chunks[i].VdevUUID +
			`",CHUNK_NUM="` + strconv.FormatUint(chunks[i].Number, 10) + `"} `
	}
	var num [24]byte
	v := reflect.ValueOf(chunks)
	for _, f := range chunkFields() {
		w.WriteString("# HELP " + f.metric + " output\n# TYPE " + f.metric +
			" " + f.typ + "\n")
		for i := range chunks {
			x := v.Index(i).FieldByIndex(f.index)
			w.WriteString(f.metric)
			w.WriteString(ls[i])
			if x.CanInt() {
				w.Write(strconv.AppendInt(num[:0], x.Int(), 10))
			} else {
				w.Write(strconv.AppendUint(num[:0], x.Uint(), 10))
			}
			w.WriteByte('\n')
		}
	}
}

// ChunkRow is one chunk in the live table.
type ChunkRow struct {
	Nisd            string `json:"nisd"`
	Vdev            string `json:"vdev"`
	Chunk           uint64 `json:"chunk"`
	S3State         string `json:"s3_state"`
	S3Lag           int64  `json:"s3_lag"`
	MetablockSeqno  int64  `json:"metablock_seqno"`
	S3SyncSeqno     int64  `json:"s3_sync_seqno"`
	DataPblks       uint64 `json:"data_pblks"`
	MetaPblks       uint64 `json:"meta_pblks"`
	ReservedPblks   uint64 `json:"reserved_pblks"`
	VblksRead       uint64 `json:"vblks_read"`
	VblksWritten    uint64 `json:"vblks_written"`
	MergeState      string `json:"merge_state"`
	MergeShallow    uint64 `json:"merge_shallow"`
	MergeFull       uint64 `json:"merge_full"`
	MergeFullDone   uint64 `json:"merge_full_done"`
	ReclaimedMerge  uint64 `json:"reclaimed_merge"`
	DefragState     string `json:"defrag_state"`
	ReclaimedDefrag uint64 `json:"reclaimed_defrag"`
}

// ChunkSorts holds the values that the live table can sort by.
var ChunkSorts = map[string]func(r *ChunkRow) int64{
	"s3_lag":     func(r *ChunkRow) int64 { return r.S3Lag },
	"written":    func(r *ChunkRow) int64 { return int64(r.VblksWritten) },
	"read":       func(r *ChunkRow) int64 { return int64(r.VblksRead) },
	"data_pblks": func(r *ChunkRow) int64 { return int64(r.DataPblks) },
	"reserved":   func(r *ChunkRow) int64 { return int64(r.ReservedPblks) },
}

// SortRows puts the highest values first.
func SortRows(rows []ChunkRow, by string) {
	val := ChunkSorts[by]
	sort.SliceStable(rows, func(a, b int) bool {
		return val(&rows[a]) > val(&rows[b])
	})
}

// Chunks returns the current rows of one VDEV, or of all.
func (n *Nisd) Chunks(vdev string) []ChunkRow {
	id := n.uuid.String()
	chunks := n.snapshot().NISDChunk
	rows := make([]ChunkRow, 0, len(chunks))
	for i := range chunks {
		c := &chunks[i]
		if vdev != "" && c.VdevUUID != vdev {
			continue
		}
		rows = append(rows, ChunkRow{id, c.VdevUUID, c.Number,
			c.S3SyncState, c.S3Lag(), c.MetablockSeqn, c.S3SyncSeqno,
			c.NumDataPblks, c.NumMetaPblks, c.NumReservedMetaPblks,
			c.VblksRead, c.VblksWritten, c.MergeInfo.FullStatus,
			c.MergeInfo.ShallowCnt, c.MergeInfo.FullCnt,
			c.MergeInfo.FullCompletedCnt, c.MergeInfo.PblksReclaimed,
			c.DefragInfo.Status, c.DefragInfo.PblksReclaimed})
	}
	return rows
}
