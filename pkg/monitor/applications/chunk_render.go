package applications

import (
	"bufio"
	"reflect"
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
