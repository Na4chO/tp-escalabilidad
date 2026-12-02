package common

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
)

type Batcher[T any] struct {
	size    int
	send    func(key string, packet external.Packet[T]) error
	mu      sync.Mutex
	clients map[clientid.ID]*batcherClient[T]
}

type batcherClient[T any] struct {
	pending map[string][]T
	tag     *batchTag
}

type batchTag struct {
	sender  string
	seq     uint64
	indexes map[string]uint32
}

func NewBatcher[T any](size int, send func(key string, packet external.Packet[T]) error) *Batcher[T] {
	return &Batcher[T]{size: max(size, 1), send: send, clients: map[clientid.ID]*batcherClient[T]{}}
}

func (b *Batcher[T]) StartBatch(clientID clientid.ID, sender string, seq uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.client(clientID).tag = &batchTag{sender: sender, seq: seq, indexes: map[string]uint32{}}
}

func (b *Batcher[T]) Add(clientID clientid.ID, key string, item T) error {
	b.mu.Lock()
	client := b.client(clientID)
	client.pending[key] = append(client.pending[key], item)
	var full []T
	if len(client.pending[key]) >= b.size {
		full = client.pending[key]
		delete(client.pending, key)
	}
	b.mu.Unlock()

	return b.sendBatch(clientID, key, full)
}

func (b *Batcher[T]) SendAt(clientID clientid.ID, key string, index uint32, item T) error {
	packet := external.Packet[T]{ClientID: clientID, Count: 1, Items: []T{item}, Index: index}
	b.mu.Lock()
	if client := b.clients[clientID]; client != nil && client.tag != nil {
		packet.Sender = client.tag.sender
		packet.Seq = client.tag.seq
	}
	b.mu.Unlock()
	return b.send(key, packet)
}

func (b *Batcher[T]) Flush(clientID clientid.ID) error {
	b.mu.Lock()
	var batches map[string][]T
	if client := b.clients[clientID]; client != nil {
		batches = client.pending
		client.pending = map[string][]T{}
	}
	b.mu.Unlock()

	var err error
	for key, items := range batches {
		err = errors.Join(err, b.sendBatch(clientID, key, items))
	}
	b.mu.Lock()
	delete(b.clients, clientID)
	b.mu.Unlock()
	return err
}

func (b *Batcher[T]) Discard(clientID clientid.ID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.clients, clientID)
}

func (b *Batcher[T]) client(clientID clientid.ID) *batcherClient[T] {
	client := b.clients[clientID]
	if client == nil {
		client = &batcherClient[T]{pending: map[string][]T{}}
		b.clients[clientID] = client
	}
	return client
}

func (b *Batcher[T]) sendBatch(clientID clientid.ID, key string, items []T) error {
	if len(items) == 0 {
		return nil
	}
	packet := external.Packet[T]{ClientID: clientID, Count: uint32(len(items)), Items: items}
	b.mu.Lock()
	if client := b.clients[clientID]; client != nil && client.tag != nil {
		packet.Sender = client.tag.sender
		packet.Seq = client.tag.seq
		packet.Index = client.tag.indexes[key]
		client.tag.indexes[key]++
	}
	b.mu.Unlock()
	return b.send(key, packet)
}

func ExchangeSender[T any](exchange middleware.Router) func(key string, packet external.Packet[T]) error {
	return func(key string, packet external.Packet[T]) error {
		data, err := packet.Encode()
		if err != nil {
			return err
		}
		return exchange.SendTo(key, middleware.Message{Body: string(data)})
	}
}

func LoadBatchSize() (int, error) {
	value := os.Getenv("BATCH_SIZE")
	if value == "" {
		return 1, nil
	}
	size, err := strconv.Atoi(value)
	if err != nil || size < 1 {
		return 0, fmt.Errorf("BATCH_SIZE must be a positive number, got %q", value)
	}
	return size, nil
}
