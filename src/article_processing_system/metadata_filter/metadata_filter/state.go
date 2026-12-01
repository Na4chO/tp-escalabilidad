package metadatafilter

import "fmt"

type counts struct {
	processed uint32
	results   uint32
	images    uint32
}

func (c counts) Encode() []byte {
	return fmt.Appendf(nil, "%d %d %d", c.processed, c.results, c.images)
}

func (counts) Decode(data []byte) (counts, error) {
	var c counts
	_, err := fmt.Sscanf(string(data), "%d %d %d", &c.processed, &c.results, &c.images)
	return c, err
}

// Apply returns the counts with those of a processed batch added
func (c counts) Apply(data []byte) (counts, error) {
	batch, err := c.Decode(data)
	if err != nil {
		return counts{}, err
	}
	return counts{processed: c.processed + batch.processed, results: c.results + batch.results, images: c.images + batch.images}, nil
}
