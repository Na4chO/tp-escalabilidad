package abstractpreprocessing

import "fmt"

type counts struct {
	processed uint32
	words     uint32 // sent to the frequency collectors
	until2020 uint32 // sent to the average calculators
	from2021  uint32 // sent to the word counters
}

func (c counts) add(other counts) counts {
	return counts{
		processed: c.processed + other.processed,
		words:     c.words + other.words,
		until2020: c.until2020 + other.until2020,
		from2021:  c.from2021 + other.from2021,
	}
}

func (c counts) Encode() []byte {
	return fmt.Appendf(nil, "%d %d %d %d", c.processed, c.words, c.until2020, c.from2021)
}

func (counts) Decode(data []byte) (counts, error) {
	var c counts
	_, err := fmt.Sscanf(string(data), "%d %d %d %d", &c.processed, &c.words, &c.until2020, &c.from2021)
	return c, err
}

func (c counts) Apply(data []byte) (counts, error) {
	batch, err := c.Decode(data)
	if err != nil {
		return counts{}, err
	}
	return c.add(batch), nil
}
