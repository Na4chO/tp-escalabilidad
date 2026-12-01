package persistence

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
)

type State[S any] interface {
	Apply(batch []byte) (S, error)
	Encode() []byte
	Decode(data []byte) (S, error)
}

type position struct {
	seq   uint64
	index uint32
}

func (p position) notAfter(other position) bool {
	return p.seq < other.seq || p.seq == other.seq && p.index <= other.index
}

func latest(a, b position) position {
	if a.notAfter(b) {
		return b
	}
	return a
}

type clientState[S State[S]] struct {
	state      S
	lastSeen   map[string]position
	walRecords int
	batches    uint64
}

const finishedFile = "finished"

type ClientStates[S State[S]] struct {
	store            *Store
	snapshotInterval int
	mu               sync.Mutex
	clients          map[clientid.ID]*clientState[S]
	finished         map[clientid.ID]bool
}

func NewClientStates[S State[S]](dir string, snapshotInterval int) (*ClientStates[S], error) {
	store, err := NewStore(dir)
	if err != nil {
		return nil, err
	}
	return &ClientStates[S]{
		store:            store,
		snapshotInterval: snapshotInterval,
		clients:          map[clientid.ID]*clientState[S]{},
		finished:         map[clientid.ID]bool{},
	}, nil
}

func (c *ClientStates[S]) Recover(restore func(clientID clientid.ID, state S)) error {
	if err := c.loadFinished(); err != nil {
		return fmt.Errorf("loading finished clients: %w", err)
	}
	names, err := c.store.Clients()
	if err != nil {
		return fmt.Errorf("listing clients: %w", err)
	}
	for _, name := range names {
		clientID, err := clientid.Parse(name)
		if err != nil {
			return err
		}
		if c.finished[clientID] {
			if err := c.store.Remove(name); err != nil {
				return fmt.Errorf("removing finished client %s: %w", name, err)
			}
			continue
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
			sender, seen, batch, err := decodeRecord(record)
			if err != nil {
				return fmt.Errorf("WAL of client %s: %w", name, err)
			}
			if client.state, err = client.state.Apply(batch); err != nil {
				return fmt.Errorf("WAL of client %s: %w", name, err)
			}
			client.lastSeen[sender] = latest(client.lastSeen[sender], seen)
		}
		client.walRecords = len(records)
		client.batches += uint64(len(records))
		c.clients[clientID] = client
		restore(clientID, client.state)
	}
	return nil
}

func (c *ClientStates[S]) View(clientID clientid.ID, view func(state S)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var state S
	if client := c.clients[clientID]; client != nil {
		state = client.state
	}
	view(state)
}

func (c *ClientStates[S]) Seen(clientID clientid.ID, sender string, seq uint64, index uint32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.finished[clientID] {
		return true
	}
	client := c.clients[clientID]
	if client == nil {
		return false
	}
	last, ok := client.lastSeen[sender]
	return ok && position{seq: seq, index: index}.notAfter(last)
}

func (c *ClientStates[S]) NextSeq(clientID clientid.ID) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if client := c.clients[clientID]; client != nil {
		return client.batches + 1
	}
	return 1
}

func (c *ClientStates[S]) Commit(clientID clientid.ID, sender string, seq uint64, index uint32, batch []byte) error {
	seen := position{seq: seq, index: index}
	if err := c.store.Append(clientID.String(), encodeRecord(sender, seen, batch)); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	client := c.clients[clientID]
	if client == nil {
		client = &clientState[S]{lastSeen: map[string]position{}}
		c.clients[clientID] = client
	}
	state, err := client.state.Apply(batch)
	if err != nil {
		return err
	}
	client.state = state
	client.lastSeen[sender] = latest(client.lastSeen[sender], seen)
	client.batches++

	client.walRecords++
	if client.walRecords < c.snapshotInterval {
		return nil
	}
	if err := c.store.Snapshot(clientID.String(), c.encodeSnapshot(client)); err != nil {
		return err
	}
	client.walRecords = 0
	return nil
}

func (c *ClientStates[S]) Remove(clientID clientid.ID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.markFinished(clientID); err != nil {
		return err
	}
	delete(c.clients, clientID)
	return c.store.Remove(clientID.String())
}

func (c *ClientStates[S]) markFinished(clientID clientid.ID) error {
	file, err := os.OpenFile(filepath.Join(c.store.dir, finishedFile), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.WriteString(clientID.String() + "\n"); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return err
	}
	c.finished[clientID] = true
	return nil
}

func (c *ClientStates[S]) loadFinished() error {
	data, err := os.ReadFile(filepath.Join(c.store.dir, finishedFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	complete := bytes.Count(data, []byte("\n"))
	for line := 0; line < complete && scanner.Scan(); line++ {
		clientID, err := clientid.Parse(scanner.Text())
		if err != nil {
			return err
		}
		c.finished[clientID] = true
	}
	return scanner.Err()
}

func encodeRecord(sender string, seen position, batch []byte) []byte {
	return append(fmt.Appendf(nil, "%s %d %d\n", sender, seen.seq, seen.index), batch...)
}

func decodeRecord(record []byte) (string, position, []byte, error) {
	header, batch, _ := bytes.Cut(record, []byte("\n"))
	var sender string
	var seen position
	if _, err := fmt.Sscanf(string(header), "%s %d %d", &sender, &seen.seq, &seen.index); err != nil {
		return "", position{}, nil, err
	}
	return sender, seen, batch, nil
}

func (c *ClientStates[S]) encodeSnapshot(client *clientState[S]) []byte {
	data := fmt.Appendf(nil, "%d %d\n", client.batches, len(client.lastSeen))
	for sender, seen := range client.lastSeen {
		data = fmt.Appendf(data, "%s %d %d\n", sender, seen.seq, seen.index)
	}
	return append(data, client.state.Encode()...)
}

func (c *ClientStates[S]) decodeSnapshot(snapshot []byte) (*clientState[S], error) {
	client := &clientState[S]{lastSeen: map[string]position{}}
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
		var seen position
		if _, err := fmt.Sscanf(line, "%s %d %d", &sender, &seen.seq, &seen.index); err != nil {
			return nil, err
		}
		client.lastSeen[sender] = seen
	}
	var empty S
	state, err := empty.Decode([]byte(rest))
	if err != nil {
		return nil, err
	}
	client.state = state
	return client, nil
}
