package applications

import (
	"fmt"
	"io"
	"sort"
)

type chunkKey struct {
	vdev string
	num  uint64
}

// chunkCounters lists the per-chunk counters that the summary accumulates.
var chunkCounters = []struct {
	metric string
	get    func(c *NISDChunkInfo) int64
}{
	{"nisd_chunks_vblks_read_total",
		func(c *NISDChunkInfo) int64 { return int64(c.VblksRead) }},
	{"nisd_chunks_vblks_written_total",
		func(c *NISDChunkInfo) int64 { return int64(c.VblksWritten) }},
	{"nisd_chunks_metablock_seqno_total",
		func(c *NISDChunkInfo) int64 { return c.MetablockSeqn }},
	{"nisd_chunks_s3_sync_seqno_total",
		func(c *NISDChunkInfo) int64 { return c.S3SyncSeqno }},
	{"nisd_chunks_merge_shallow_total",
		func(c *NISDChunkInfo) int64 { return int64(c.MergeInfo.ShallowCnt) }},
	{"nisd_chunks_merge_full_total",
		func(c *NISDChunkInfo) int64 { return int64(c.MergeInfo.FullCnt) }},
	{"nisd_chunks_merge_full_completed_total",
		func(c *NISDChunkInfo) int64 { return int64(c.MergeInfo.FullCompletedCnt) }},
	{"nisd_chunks_pblks_reclaimed_merge_total",
		func(c *NISDChunkInfo) int64 { return int64(c.MergeInfo.PblksReclaimed) }},
	{"nisd_chunks_pblks_reclaimed_defrag_total",
		func(c *NISDChunkInfo) int64 { return int64(c.DefragInfo.PblksReclaimed) }},
}

const numChunkCounters = 9

var chunkGauges = []struct {
	metric string
	get    func(c *NISDChunkInfo) int64
}{
	{"nisd_chunks_data_pblks",
		func(c *NISDChunkInfo) int64 { return int64(c.NumDataPblks) }},
	{"nisd_chunks_meta_pblks",
		func(c *NISDChunkInfo) int64 { return int64(c.NumMetaPblks) }},
	{"nisd_chunks_reserved_meta_pblks",
		func(c *NISDChunkInfo) int64 { return int64(c.NumReservedMetaPblks) }},
}

var chunkDists = []struct {
	metric string
	get    func(c *NISDChunkInfo) int64
}{
	{"nisd_chunks_s3_lag", (*NISDChunkInfo).S3Lag},
	{"nisd_chunks_reserved_meta_pblks_dist",
		func(c *NISDChunkInfo) int64 { return int64(c.NumReservedMetaPblks) }},
}

var chunkDistBounds = [...]int64{0, 1, 4, 16, 64, 256, 1024, 4096, 16384}

// S3Lag is the number of metablocks that are not yet in S3.
func (c *NISDChunkInfo) S3Lag() int64 {
	return max(0, c.MetablockSeqn-max(c.S3SyncSeqno, -1))
}

// ChunkSummary reduces the chunks of one NISD to a fixed number of series.
type ChunkSummary struct {
	last   []NISDChunkInfo // the same slice that the live table uses
	totals [numChunkCounters]int64
	count  int
	gauges []int64
	states map[[2]string]int
	dists  [][len(chunkDistBounds) + 1]int64
	maxes  []int64
	// partial is set when the NISD left some chunks out
	partial bool
}

// Update adds the growth of each counter since the last call. The totals start
// at 0 and a chunk adds nothing when it is first seen. A chunk that arrives or
// leaves thus never moves a total, which rate() would show as a peak.
// The caller must not change chunks after this call.
func (s *ChunkSummary) Update(chunks []NISDChunkInfo) {
	find := chunkFinder(s.last)
	s.count = len(chunks)
	s.gauges = make([]int64, len(chunkGauges))
	s.states = make(map[[2]string]int)
	s.dists = make([][len(chunkDistBounds) + 1]int64, len(chunkDists))
	s.maxes = make([]int64, len(chunkDists))

	for i := range chunks {
		c := &chunks[i]
		prev := find(i, c)

		for j := range chunkCounters {
			if prev == nil {
				break
			}
			cur := chunkCounters[j].get(c)
			if d := cur - chunkCounters[j].get(prev); d >= 0 {
				s.totals[j] += d
			} else { // the NISD restarted
				s.totals[j] += max(0, cur)
			}
		}

		for j := range chunkGauges {
			s.gauges[j] += chunkGauges[j].get(c)
		}
		for j := range chunkDists {
			v := chunkDists[j].get(c)
			b := sort.Search(len(chunkDistBounds), func(k int) bool {
				return v <= chunkDistBounds[k]
			})
			s.dists[j][b]++
			s.maxes[j] = max(s.maxes[j], v)
		}
		s.states[[2]string{"s3-sync", c.S3SyncState}]++
		s.states[[2]string{"merge-shallow", c.MergeInfo.ShallowStatus}]++
		s.states[[2]string{"merge-full", c.MergeInfo.FullStatus}]++
		s.states[[2]string{"defrag", c.DefragInfo.Status}]++
		s.states[[2]string{"scrub", c.ScrubInfo.Status}]++
	}
	s.last = chunks
}

// chunkFinder returns a function that finds chunk c, now at position i, in
// last. The order rarely changes, so it makes an index only when it must.
func chunkFinder(last []NISDChunkInfo) func(int, *NISDChunkInfo) *NISDChunkInfo {
	var index map[chunkKey]int
	return func(i int, c *NISDChunkInfo) *NISDChunkInfo {
		if i < len(last) && last[i].Number == c.Number &&
			last[i].VdevUUID == c.VdevUUID {
			return &last[i]
		}
		if index == nil {
			index = make(map[chunkKey]int, len(last))
			for j := range last {
				index[chunkKey{last[j].VdevUUID, last[j].Number}] = j
			}
		}
		if j, ok := index[chunkKey{c.VdevUUID, c.Number}]; ok {
			return &last[j]
		}
		return nil
	}
}

// WriteProm writes the summary as Prometheus text. labels is `K="v",...`.
func (s *ChunkSummary) WriteProm(w io.Writer, labels string) {
	one := func(name, typ string, v int64) {
		fmt.Fprintf(w, "# TYPE %s %s\n%s{%s} %d\n", name, typ, name, labels, v)
	}
	one("nisd_chunks_count", "gauge", int64(s.count))
	partial := int64(0)
	if s.partial {
		partial = 1
	}
	one("nisd_chunks_partial", "gauge", partial)
	for i, g := range s.gauges {
		one(chunkGauges[i].metric, "gauge", g)
	}
	for i, c := range chunkCounters {
		one(c.metric, "counter", s.totals[i])
	}
	fmt.Fprint(w, "# TYPE nisd_chunks_state gauge\n")
	for k, n := range s.states {
		fmt.Fprintf(w, "nisd_chunks_state{%s,KIND=%q,STATE=%q} %d\n",
			labels, k[0], k[1], n)
	}
	for i, d := range chunkDists {
		if s.dists == nil {
			break
		}
		fmt.Fprintf(w, "# TYPE %s_bucket gauge\n", d.metric)
		sum := int64(0)
		for b, n := range s.dists[i] {
			sum += n
			le := "+Inf"
			if b < len(chunkDistBounds) {
				le = fmt.Sprint(chunkDistBounds[b])
			}
			fmt.Fprintf(w, "%s_bucket{%s,le=%q} %d\n",
				d.metric, labels, le, sum)
		}
		one(d.metric+"_max", "gauge", s.maxes[i])
	}
}
