package frequencycollector

import (
	"encoding/json"
	"fmt"

	"github.com/Na4chO/tp-escalabilidad/common/inner"
)

type freqState struct {
	Words     map[string]*idiomsFrequency `json:"words"`
	Processed uint32                      `json:"processed"`
	Results   uint32                      `json:"results"`
}

type batchRecord struct {
	Items   []inner.AbstractWords `json:"items"`
	Results uint32                `json:"results"`
}

func (r batchRecord) Encode() ([]byte, error) {
	data, err := json.Marshal(r)
	if err != nil {
		return nil, fmt.Errorf("encoding batch record: %w", err)
	}
	return data, nil
}

func (s freqState) Encode() []byte {
	data, _ := json.Marshal(s)
	return data
}

func (freqState) Decode(data []byte) (freqState, error) {
	var s freqState
	if err := json.Unmarshal(data, &s); err != nil {
		return freqState{}, fmt.Errorf("decoding frequency state: %w", err)
	}
	return s, nil
}

func (s freqState) Apply(data []byte) (freqState, error) {
	var record batchRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return freqState{}, fmt.Errorf("decoding batch record: %w", err)
	}

	if s.Words == nil {
		s.Words = map[string]*idiomsFrequency{}
	}
	get := func(word string) *idiomsFrequency {
		freq, ok := s.Words[word]
		if !ok {
			freq = &idiomsFrequency{}
			s.Words[word] = freq
		}
		return freq
	}
	for _, abstractWords := range record.Items {
		countWords(get, abstractWords)
	}

	s.Processed += uint32(len(record.Items))
	s.Results += record.Results
	return s, nil
}

func (s freqState) intersections(batch []inner.AbstractWords) [][]string {
	scratch := map[string]*idiomsFrequency{}
	get := func(word string) *idiomsFrequency {
		freq, ok := scratch[word]
		if !ok {
			freq = &idiomsFrequency{}
			if committed, found := s.Words[word]; found {
				*freq = *committed
			}
			scratch[word] = freq
		}
		return freq
	}

	result := make([][]string, len(batch))
	for i, abstractWords := range batch {
		result[i] = countWords(get, abstractWords)
	}
	return result
}
