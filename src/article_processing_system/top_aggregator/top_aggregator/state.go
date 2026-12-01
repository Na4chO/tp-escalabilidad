package topaggregator

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/Na4chO/tp-escalabilidad/common/inner"
)

type topState struct {
	Top      []inner.WordCount `json:"top"`
	Received uint32            `json:"received"`
	Expected uint32            `json:"expected"`
	HasEOF   bool              `json:"has_eof"`
}

type topRecord struct {
	Top      []inner.WordCount `json:"top,omitempty"`
	Received uint32            `json:"received,omitempty"`
	EOF      bool              `json:"eof,omitempty"`
	Total    uint32            `json:"total,omitempty"`
}

func (r topRecord) Encode() ([]byte, error) {
	data, err := json.Marshal(r)
	if err != nil {
		return nil, fmt.Errorf("encoding top record: %w", err)
	}
	return data, nil
}

func (s topState) Encode() []byte {
	data, _ := json.Marshal(s)
	return data
}

func (topState) Decode(data []byte) (topState, error) {
	var s topState
	if err := json.Unmarshal(data, &s); err != nil {
		return topState{}, fmt.Errorf("decoding top state: %w", err)
	}
	return s, nil
}

func (s topState) Apply(data []byte) (topState, error) {
	var record topRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return topState{}, fmt.Errorf("decoding top record: %w", err)
	}

	if record.EOF {
		s.HasEOF = true
		s.Expected = record.Total
		return s, nil
	}
	s.Top = record.Top
	s.Received += record.Received
	return s, nil
}

func (s topState) complete() bool {
	return s.HasEOF && s.Received >= s.Expected
}

func (s topState) merge(partialTops []inner.PartialTop, topSize int) topRecord {
	top := s.Top
	for _, partialTop := range partialTops {
		incoming := slices.Clone(partialTop.Top)
		slices.SortFunc(incoming, compareWordCounts)
		top = mergeTops(top, incoming, topSize)
	}
	return topRecord{Top: top, Received: uint32(len(partialTops))}
}

func compareWordCounts(a, b inner.WordCount) int {
	if byCount := cmp.Compare(b.Count, a.Count); byCount != 0 {
		return byCount
	}
	return cmp.Compare(a.Word, b.Word)
}

func mergeTops(current, incoming []inner.WordCount, topSize int) []inner.WordCount {
	if len(incoming) == 0 {
		return current
	}
	if len(current) == 0 {
		if len(incoming) > topSize {
			return incoming[:topSize]
		}
		return incoming
	}

	newTop := make([]inner.WordCount, min(topSize, len(current)+len(incoming)))

	i, j := 0, 0
	for (i+j < topSize) && (i < len(current) || j < len(incoming)) {
		switch {
		case j >= len(incoming):
			newTop[i+j] = current[i]
			i++
		case i >= len(current):
			newTop[i+j] = incoming[j]
			j++
		case current[i].Count < incoming[j].Count:
			newTop[i+j] = incoming[j]
			j++
		case current[i].Count == incoming[j].Count && incoming[j].Word < current[i].Word:
			newTop[i+j] = incoming[j]
			j++
		default:
			newTop[i+j] = current[i]
			i++
		}
	}

	return newTop
}
