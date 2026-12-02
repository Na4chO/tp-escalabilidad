package calculator

import "fmt"

type stats struct {
	words     uint64
	abstracts uint64
}

func (s stats) Encode() []byte {
	return fmt.Appendf(nil, "%d %d", s.words, s.abstracts)
}

func (stats) Decode(data []byte) (stats, error) {
	var s stats
	_, err := fmt.Sscanf(string(data), "%d %d", &s.words, &s.abstracts)
	return s, err
}

func (s stats) Apply(data []byte) (stats, error) {
	batch, err := s.Decode(data)
	if err != nil {
		return stats{}, err
	}
	return stats{words: s.words + batch.words, abstracts: s.abstracts + batch.abstracts}, nil
}
