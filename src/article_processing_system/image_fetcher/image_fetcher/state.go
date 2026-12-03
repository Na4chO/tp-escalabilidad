package imagefetcher

import "fmt"

type counts struct {
	processed uint32
	sent      uint32
}

func (c counts) Encode() []byte {
	return fmt.Appendf(nil, "%d %d", c.processed, c.sent)
}

func (counts) Decode(data []byte) (counts, error) {
	var c counts
	_, err := fmt.Sscanf(string(data), "%d %d", &c.processed, &c.sent)
	return c, err
}

func (c counts) Apply(data []byte) (counts, error) {
	batch, err := c.Decode(data)
	if err != nil {
		return counts{}, err
	}
	return counts{processed: c.processed + batch.processed, sent: c.sent + batch.sent}, nil
}
