package health

import (
	"fmt"
	"math"
	"slices"
)

type Failures map[string]int

// | count (1B) | count × ( nameLen (1B) | name | failures (1B) ) |
func EncodeFailures(failures Failures) []byte {
	names := make([]string, 0, len(failures))
	for name, count := range failures {
		if count > 0 && len(name) <= math.MaxUint8 {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	slices.Sort(names)

	buf := []byte{0}
	for _, name := range names {
		if buf[0] == math.MaxUint8 || len(buf)+2+len(name) > MaxPayloadSize {
			break
		}
		buf = append(buf, byte(len(name)))
		buf = append(buf, name...)
		buf = append(buf, byte(min(failures[name], math.MaxUint8)))
		buf[0]++
	}
	return buf
}

func DecodeFailures(data []byte) (Failures, error) {
	failures := Failures{}
	if len(data) == 0 {
		return failures, nil
	}

	count, pos := int(data[0]), 1
	for range count {
		if pos >= len(data) {
			return nil, fmt.Errorf("health: failures payload truncated")
		}
		nameLen := int(data[pos])
		pos++
		if pos+nameLen+1 > len(data) {
			return nil, fmt.Errorf("health: failures payload truncated")
		}
		name := string(data[pos : pos+nameLen])
		failures[name] = int(data[pos+nameLen])
		pos += nameLen + 1
	}
	if pos != len(data) {
		return nil, fmt.Errorf("health: %d trailing bytes in failures payload", len(data)-pos)
	}
	return failures, nil
}
