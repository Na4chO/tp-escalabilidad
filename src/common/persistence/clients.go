package persistence

import (
	"bytes"
	"fmt"
	"strings"
	"sync"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
)

type State[S any] interface {
	Apply(batch []byte) (S, error)
	Encode() []byte
	Decode(data []byte) (S, error)
}

type clientState[S State[S]] struct {
	state      S
	lastSeen   map[string]uint64
	walRecords int
	batches    uint64
}

type ClientStates[S State[S]] struct {
	store            *Store
	snapshotInterval int
	mu               sync.Mutex
	clients          map[clientid.ID]*clientState[S]
}

func NewClientStates[S State[S]](dir string, snapshotInterval int) (*ClientStates[S], error) {
	store, err := NewStore(dir)
	if err != nil {
		return nil, err
	}
	return &ClientStates[S]{store: store, snapshotInterval: snapshotInterval, clients: map[clientid.ID]*clientState[S]{}}, nil
}

func (c *ClientStates[S]) Recover(restore func(clientID clientid.ID, state S)) error {
	names, err := c.store.Clients()
	if err != nil {
		return fmt.Errorf("listing clients: %w", err)
	}
	for _, name := range names {
		clientID, err := clientid.Parse(name)
		if err != nil {
			return err
		}
		snapshot, records, err := c.store.Load(name)
		if err != nil {
			return fmt.Errorf("loading client %s: %w", name, err)
		}

		client, err := c.decodeSnapshot(snapshot)
		if err != nil {
			return fmt.Errorf("snapshot of client %s: %w", name, err)
		}
		for _, record := range records {
			sender, seq, batch, err := decodeRecord(record)
			if err != nil {
				return fmt.Errorf("WAL of client %s: %w", name, err)
			}
			if client.state, err = client.state.Apply(batch); err != nil {
				return fmt.Errorf("WAL of client %s: %w", name, err)
			}
			client.lastSeen[sender] = max(client.lastSeen[sender], seq)
		}
		client.walRecords = len(records)
		client.batches += uint64(len(records))
		c.clients[clientID] = client
		restore(clientID, client.state)
	}
	return nil
}

func (c *ClientStates[S]) Seen(clientID clientid.ID, sender string, seq uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	client := c.clients[clientID]
	return client != nil && seq <= client.lastSeen[sender]
}

func (c *ClientStates[S]) State(clientID clientid.ID) S {
	c.mu.Lock()
	defer c.mu.Unlock()
	if client := c.clients[clientID]; client != nil {
		return client.state
	}
	var empty S
	return empty
}

func (c *ClientStates[S]) NextSeq(clientID clientid.ID) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if client := c.clients[clientID]; client != nil {
		return client.batches + 1
	}
	return 1
}

func (c *ClientStates[S]) Commit(clientID clientid.ID, sender string, seq uint64, batch []byte) error {
	if err := c.store.Append(clientID.String(), encodeRecord(sender, seq, batch)); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	client := c.clients[clientID]
	if client == nil {
		client = &clientState[S]{lastSeen: map[string]uint64{}}
		c.clients[clientID] = client
	}
	state, err := client.state.Apply(batch)
	if err != nil {
		return err
	}
	client.state = state
	client.lastSeen[sender] = max(client.lastSeen[sender], seq)
	client.batches++

	client.walRecords++
	if c.snapshotInterval == 0 || client.walRecords < c.snapshotInterval {
		return nil
	}
	if err := c.store.Snapshot(clientID.String(), c.encodeSnapshot(client)); err != nil {
		return err
	}
	client.walRecords = 0
	return nil
}

func (c *ClientStates[S]) Records(clientID clientid.ID, handle func(batch []byte) error) error {
	_, records, err := c.store.Load(clientID.String())
	if err != nil {
		return err
	}
	for _, record := range records {
		_, _, batch, err := decodeRecord(record)
		if err != nil {
			return err
		}
		if err := handle(batch); err != nil {
			return err
		}
	}
	return nil
}

func (c *ClientStates[S]) Remove(clientID clientid.ID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.clients, clientID)
	return c.store.Remove(clientID.String())
}

func encodeRecord(sender string, seq uint64, batch []byte) []byte {
	return append(fmt.Appendf(nil, "%s %d\n", sender, seq), batch...)
}

func decodeRecord(record []byte) (string, uint64, []byte, error) {
	header, batch, _ := bytes.Cut(record, []byte("\n"))
	var sender string
	var seq uint64
	if _, err := fmt.Sscanf(string(header), "%s %d", &sender, &seq); err != nil {
		return "", 0, nil, err
	}
	return sender, seq, batch, nil
}

func (c *ClientStates[S]) encodeSnapshot(client *clientState[S]) []byte {
	data := fmt.Appendf(nil, "%d %d\n", client.batches, len(client.lastSeen))
	for sender, seq := range client.lastSeen {
		data = fmt.Appendf(data, "%s %d\n", sender, seq)
	}
	return append(data, client.state.Encode()...)
}

func (c *ClientStates[S]) decodeSnapshot(snapshot []byte) (*clientState[S], error) {
	client := &clientState[S]{lastSeen: map[string]uint64{}}
	if len(snapshot) == 0 {
		return client, nil
	}
	lines := strings.SplitN(string(snapshot), "\n", 2)
	var senders int
	if _, err := fmt.Sscanf(lines[0], "%d %d", &client.batches, &senders); err != nil || len(lines) < 2 {
		return nil, fmt.Errorf("malformed snapshot header %q", lines[0])
	}
	rest := lines[1]
	for range senders {
		var line string
		line, rest, _ = strings.Cut(rest, "\n")
		var sender string
		var seq uint64
		if _, err := fmt.Sscanf(line, "%s %d", &sender, &seq); err != nil {
			return nil, err
		}
		client.lastSeen[sender] = seq
	}
	var empty S
	state, err := empty.Decode([]byte(rest))
	if err != nil {
		return nil, err
	}
	client.state = state
	return client, nil
}
