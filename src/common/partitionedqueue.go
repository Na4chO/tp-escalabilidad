package common

import (
	"sync"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
)

type PartitionedQueue[T any] struct {
	exchange   middleware.Router
	name       string
	sender     string
	partitions int
	batcher    *Batcher[T]
	mu         sync.Mutex
	clients    map[clientid.ID]*partitionedClient
}

type partitionedClient struct {
	next int
	seq  uint64
	sent uint32
}

func NewPartitionedQueue[T any](exchange string, sender string, partitions int, settings middleware.ConnSettings, batchSize int) (*PartitionedQueue[T], error) {
	router, err := middleware.CreateExchangeMiddleware(exchange, nil, settings, "")
	if err != nil {
		return nil, err
	}
	if err := DeclarePartitionQueues(router, exchange, partitions); err != nil {
		router.Close()
		return nil, err
	}
	q := &PartitionedQueue[T]{
		exchange:   router,
		name:       exchange,
		sender:     sender,
		partitions: partitions,
		clients:    map[clientid.ID]*partitionedClient{},
	}
	q.batcher = NewBatcher(batchSize, func(_ string, packet external.Packet[T]) error { return q.sendBatch(packet) })
	return q, nil
}

func NewPartitionConsumer[T any](exchange string, partition int, settings middleware.ConnSettings, batchSize int) (*PacketQueue[T], error) {
	key := PartitionKey(exchange, partition)
	router, err := middleware.CreateExchangeMiddleware(exchange, []string{key}, settings, key)
	if err != nil {
		return nil, err
	}
	return newPacketQueue[T](router, batchSize), nil
}

func (q *PartitionedQueue[T]) SendData(clientID clientid.ID, item T) error {
	q.mu.Lock()
	q.client(clientID).sent++
	q.mu.Unlock()
	return q.batcher.Add(clientID, "", item)
}

func (q *PartitionedQueue[T]) SendEOF(clientID clientid.ID) error {
	if err := q.batcher.Flush(clientID); err != nil {
		return err
	}

	q.mu.Lock()
	total := q.client(clientID).sent
	delete(q.clients, clientID)
	q.mu.Unlock()

	eof := external.Packet[T]{ClientID: clientID, Sender: q.sender, IsEof: true, Total: total}
	return q.send(ClientPartition(clientID, q.partitions), eof)
}

func (q *PartitionedQueue[T]) Discard(clientID clientid.ID) {
	q.batcher.Discard(clientID)

	q.mu.Lock()
	delete(q.clients, clientID)
	q.mu.Unlock()
}

func (q *PartitionedQueue[T]) SendTerminate(clientID clientid.ID) error {
	q.Discard(clientID)
	return BroadcastTerminate(q.exchange, q.name, q.partitions, clientID)
}

func (q *PartitionedQueue[T]) Close() error {
	return q.exchange.Close()
}

func (q *PartitionedQueue[T]) sendBatch(packet external.Packet[T]) error {
	q.mu.Lock()
	client := q.client(packet.ClientID)
	partition := client.next
	client.next = (partition + 1) % q.partitions
	client.seq++
	packet.Sender = q.sender
	packet.Seq = client.seq
	q.mu.Unlock()
	return q.send(partition, packet)
}

func (q *PartitionedQueue[T]) client(clientID clientid.ID) *partitionedClient {
	client := q.clients[clientID]
	if client == nil {
		client = &partitionedClient{}
		q.clients[clientID] = client
	}
	return client
}

func (q *PartitionedQueue[T]) send(partition int, packet external.Packet[T]) error {
	data, err := packet.Encode()
	if err != nil {
		return err
	}
	return q.exchange.SendTo(PartitionKey(q.name, partition), middleware.Message{Body: string(data)})
}
