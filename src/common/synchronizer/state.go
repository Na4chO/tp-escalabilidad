package synchronizer

import "fmt"

type clientSync struct {
	processed   uint32
	sent        uint32
	closing     bool
	total       uint32
	coordinator bool
	peerCounts  map[string]uint32
	peerSent    map[string]uint32
	synced      bool
	finishing   bool
}

func newClientSync() *clientSync {
	return &clientSync{peerCounts: map[string]uint32{}, peerSent: map[string]uint32{}}
}

func (c *clientSync) apply(event string) error {
	var msgType, instance string
	var count, total uint32
	if _, err := fmt.Sscanf(event, "%s", &msgType); err != nil {
		return fmt.Errorf("sync event %q: %w", event, err)
	}

	var err error
	switch msgType {
	case "EOF":
		_, err = fmt.Sscanf(event, "EOF %d", &total)
		c.closing = true
		c.total = total
		c.coordinator = true
	case "PEER":
		_, err = fmt.Sscanf(event, "PEER %s %d %d", &instance, &count, &total)
		if !c.closing {
			c.closing = true
			c.total = total
		}
		c.peerCounts[instance] = count
	case "FINISHED":
		_, err = fmt.Sscanf(event, "FINISHED %s %d", &instance, &count)
		c.peerSent[instance] = count
	default:
		err = fmt.Errorf("unknown message type %q", msgType)
	}
	if err != nil {
		return fmt.Errorf("sync event %q: %w", event, err)
	}
	return nil
}

func (c *clientSync) consumed() bool {
	var consumed uint32
	for _, count := range c.peerCounts {
		consumed += count
	}
	return consumed == c.total
}

func (c *clientSync) sentTotal() (uint32, bool) {
	var total uint32
	for instance := range c.peerCounts {
		sent, ok := c.peerSent[instance]
		if !ok {
			return 0, false
		}
		total += sent
	}
	return total, true
}
