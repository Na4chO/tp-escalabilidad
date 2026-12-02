package counter

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"

	"github.com/Na4chO/tp-escalabilidad/common/inner"
)

const averagePrefix = "AVG "

type state struct {
	processed  uint32
	hasAverage bool
	average    float64
}

func (s state) Encode() []byte {
	return fmt.Appendf(nil, "%d %t %s", s.processed, s.hasAverage, strconv.FormatFloat(s.average, 'g', -1, 64))
}

func (state) Decode(data []byte) (state, error) {
	var s state
	_, err := fmt.Sscanf(string(data), "%d %t %g", &s.processed, &s.hasAverage, &s.average)
	return s, err
}

func (s state) Apply(batch []byte) (state, error) {
	if value, ok := strings.CutPrefix(string(batch), averagePrefix); ok {
		average, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return state{}, err
		}
		s.hasAverage = true
		s.average = average
		return s, nil
	}
	s.processed += uint32(bytes.Count(batch, []byte("\n")))
	return s, nil
}

func encodeAverage(average float64) []byte {
	return []byte(averagePrefix + strconv.FormatFloat(average, 'g', -1, 64))
}

func encodeCounts(items []inner.AbstractWordCount) []byte {
	var data []byte
	for _, item := range items {
		data = fmt.Appendf(data, "%d %s\n", item.Count, item.Url)
	}
	return data
}

func scanCounts(batch []byte, handle func(url string, count uint32) error) error {
	for line := range strings.Lines(string(batch)) {
		value, url, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		count, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return fmt.Errorf("malformed word count %q: %w", line, err)
		}
		if err := handle(url, uint32(count)); err != nil {
			return err
		}
	}
	return nil
}
