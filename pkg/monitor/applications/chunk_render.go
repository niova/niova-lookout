package applications

import (
	"bufio"
	"net/http"
	"strconv"
	"time"

	ph "github.com/00pauln00/niova-lookout/pkg/prometheusHandler"
)

type chunkMetric struct {
	name, typ string
	get       func(c *NISDChunkInfo) float64
}

// chunkMetrics lists the metrics of a chunk. Each one adds a series for each
// chunk to Prometheus, so add only what a dashboard or an alert needs.
// ChunkQuery must select their keys.
var chunkMetrics = []chunkMetric{
	{"nisd_chunk_vblks_read", "counter",
		func(c *NISDChunkInfo) float64 { return float64(c.VblksRead) }},
	{"nisd_chunk_vblks_written", "counter",
		func(c *NISDChunkInfo) float64 { return float64(c.VblksWritten) }},
	{"nisd_chunk_metablock_seqno", "counter",
		func(c *NISDChunkInfo) float64 { return float64(c.MetablockSeqn) }},
	{"nisd_chunk_s3_sync_seqno", "counter",
		func(c *NISDChunkInfo) float64 { return float64(c.S3SyncSeqno) }},
	{"nisd_chunk_num_data_pblks", "gauge",
		func(c *NISDChunkInfo) float64 { return float64(c.NumDataPblks) }},
	{"nisd_chunk_num_meta_pblks", "gauge",
		func(c *NISDChunkInfo) float64 { return float64(c.NumMetaPblks) }},
	{"nisd_chunk_num_reserved_meta_pblks", "gauge",
		func(c *NISDChunkInfo) float64 { return float64(c.NumReservedMetaPblks) }},
	{"nisd_chunk_merge_shallow_cnt", "counter",
		func(c *NISDChunkInfo) float64 { return float64(c.MergeInfo.ShallowCnt) }},
	{"nisd_chunk_merge_full_cnt", "counter",
		func(c *NISDChunkInfo) float64 { return float64(c.MergeInfo.FullCnt) }},
	{"nisd_chunk_merge_full_completed_cnt", "counter",
		func(c *NISDChunkInfo) float64 { return float64(c.MergeInfo.FullCompletedCnt) }},
	{"nisd_chunk_pblks_reclaimed_mb_merge", "counter",
		func(c *NISDChunkInfo) float64 { return float64(c.MergeInfo.PblksReclaimed) }},
	{"nisd_chunk_pblks_reclaimed_defrag", "counter",
		func(c *NISDChunkInfo) float64 { return float64(c.DefragInfo.PblksReclaimed) }},
}

// chunkSpaceMetrics are for chunks with a space usage result only.
var chunkSpaceMetrics = []chunkMetric{
	{"nisd_chunk_space_dpblks", "gauge",
		func(c *NISDChunkInfo) float64 { return float64(c.SpaceUsage.Dpblks) }},
	{"nisd_chunk_space_trimmed_vblks", "gauge",
		func(c *NISDChunkInfo) float64 { return float64(c.SpaceUsage.TrimmedVblks) }},
	{"nisd_chunk_space_stranded_pct", "gauge",
		func(c *NISDChunkInfo) float64 { return c.SpaceUsage.Pct.Stranded }},
	{"nisd_chunk_space_fragmented_pct", "gauge",
		func(c *NISDChunkInfo) float64 { return c.SpaceUsage.Pct.Fragmented }},
}

// hasSpaceUsage is false before the first full merge that counts the whole
// chunk. The zeros of that time would look like "nothing to reclaim".
func (c *NISDChunkInfo) hasSpaceUsage() bool {
	return c.SpaceUsage != nil && c.SpaceUsage.Seqno >= 0
}

// WriteChunks writes the metrics of each chunk. It writes nothing when the
// chunks are too old, so that a graph shows a gap and not a flat line.
func (n *Nisd) WriteChunks(labels map[string]string, w http.ResponseWriter,
	r *http.Request) {
	info, at := n.chunkSnapshot()
	if len(info.NISDRootEntry) == 0 ||
		time.Since(at) > 3*max(ChunkInterval, time.Minute) {
		return
	}
	base := ph.LabelString(n.addLabels(labels, &info))

	ls := make([]string, len(info.NISDChunk))
	for i := range info.NISDChunk {
		c := &info.NISDChunk[i]
		ls[i] = "{" + base + `,VDEV_UUID="` + c.VdevUUID +
			`",CHUNK_NUM="` + strconv.FormatUint(c.Number, 10) + `"} `
	}

	out := bufio.NewWriterSize(w, 1<<16)
	defer out.Flush()
	var num [32]byte
	write := func(m chunkMetric, space bool) {
		if r.Context().Err() != nil {
			return // the client is gone
		}
		out.WriteString("# TYPE " + m.name + " " + m.typ + "\n")
		for i := range info.NISDChunk {
			c := &info.NISDChunk[i]
			if space && !c.hasSpaceUsage() {
				continue
			}
			out.WriteString(m.name)
			out.WriteString(ls[i])
			out.Write(strconv.AppendFloat(num[:0], m.get(c), 'f', -1, 64))
			out.WriteByte('\n')
		}
	}
	for _, m := range chunkMetrics {
		write(m, false)
	}
	for _, m := range chunkSpaceMetrics {
		write(m, true)
	}
}
