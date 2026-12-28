package applications

import (
	"encoding/json"
	"fmt"
	"io"
)

// DecodeCtlIfOut decodes ctl-interface output one chunk at a time, so it never
// holds the whole file. After an error the result has the sections before it.
func DecodeCtlIfOut(r io.Reader, chunkHint int) (CtlIfOut, error) {
	out := CtlIfOut{}
	dec := json.NewDecoder(r)

	if err := expectDelim(dec, '{'); err != nil {
		return out, err
	}
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return out, err
		}
		key, _ := t.(string)

		if key != "nisd_chunks" {
			var raw json.RawMessage
			if err := dec.Decode(&raw); err != nil {
				return out, fmt.Errorf("section %s: %w", key, err)
			}
			// Let the struct tags of CtlIfOut select the field
			doc := make([]byte, 0, len(raw)+len(key)+8)
			doc = fmt.Appendf(doc, `{%q:`, key)
			doc = append(append(doc, raw...), '}')
			if err := json.Unmarshal(doc, &out); err != nil {
				return out, fmt.Errorf("section %s: %w", key, err)
			}
			continue
		}

		if err := expectDelim(dec, '['); err != nil {
			return out, err
		}
		out.NISDChunk = make([]NISDChunkInfo, 0, chunkHint)
		seen := map[string]string{}
		for dec.More() {
			var c NISDChunkInfo
			if err := dec.Decode(&c); err != nil {
				return out, fmt.Errorf("chunk %d: %w",
					len(out.NISDChunk), err)
			}
			for _, s := range []*string{&c.VdevUUID, &c.Type, &c.S3SyncState,
				&c.StashPblkStates, &c.MergeInfo.ShallowStatus,
				&c.MergeInfo.FullStatus, &c.DefragInfo.Status,
				&c.ScrubInfo.Status, &c.ScrubInfo.LastScrub,
				&c.RollbackInfo.LastRbDate, &c.RollbackInfo.LastRbStatus} {
				share(seen, s)
			}
			out.NISDChunk = append(out.NISDChunk, c)
		}
		if err := expectDelim(dec, ']'); err != nil {
			return out, err
		}
	}
	return out, expectDelim(dec, '}')
}

// share makes equal strings use the same memory. Chunks repeat a few states.
func share(seen map[string]string, s *string) {
	if v, ok := seen[*s]; ok {
		*s = v
	} else {
		seen[*s] = *s
	}
}

func expectDelim(dec *json.Decoder, want json.Delim) error {
	t, err := dec.Token()
	if err != nil {
		return err
	}
	if t != want {
		return fmt.Errorf("offset %d: got %v, want %v",
			dec.InputOffset(), t, want)
	}
	return nil
}
