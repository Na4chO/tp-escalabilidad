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
	next       map[clientid.ID]int
	seqs       map[clientid.ID]uint64
	sent       map[clientid.ID]uint32
}

func NewPartitionedQueue[T any](exchange string, sender string, partitions int, settings middleware.ConnSettings, batchSize int) (*PartitionedQueue[T], error) {
	if err := DeclarePartitions(exchange, partitions, settings); err != nil {
		return nil, err
	}
	router, err := middleware.CreateExchangeMiddleware(exchange, "", nil, settings)
	if err != nil {
		return nil, err
	}
	q := &PartitionedQueue[T]{
		exchange:   router,
		name:       exchange,
		sender:     sender,
		partitions: partitions,
		next:       map[clientid.ID]int{},
		seqs:       map[clientid.ID]uint64{},
		sent:       map[clientid.ID]uint32{},
	}
	q.batcher = NewBatcher(batchSize, func(_ string, packet external.Packet[T]) error { return q.sendBatch(packet) })
	return q, nil
}

func DeclarePartitions(exchange string, partitions int, settings middleware.ConnSettings) error {
	for i := range partitions {
		key := PartitionKey(exchange, i)
		if err := middleware.DeclareQueue(exchange, key, []string{key}, settings); err != nil {
			return err
		}
	}
	return nil
}

func NewPartitionConsumer[T any](exchange string, partition int, settings middleware.ConnSettings, batchSize int) (*PacketQueue[T], error) {
	key := PartitionKey(exchange, partition)
	router, err := middleware.CreateExchangeMiddleware(exchange, key, []string{key}, settings)
	if err != nil {
		return nil, err
	}
	return newPacketQueue[T](router, batchSize), nil
}

func (q *PartitionedQueue[T]) SendData(clientID clientid.ID, item T) error {
	q.mu.Lock()
	q.sent[clientID]++
	q.mu.Unlock()
	return q.batcher.Add(clientID, "", item)
}

func (q *PartitionedQueue[T]) SendEOF(clientID clientid.ID) error {
	if err := q.batcher.Flush(clientID); err != nil {
		return err
	}

	q.mu.Lock()
	total := q.sent[clientID]
	delete(q.sent, clientID)
	delete(q.next, clientID)
	delete(q.seqs, clientID)
	q.mu.Unlock()

	eof := external.Packet[T]{ClientID: clientID, Sender: q.sender, IsEof: true, Total: total}
	return q.send(ClientPartition(clientID, q.partitions), eof)
}

func (q *PartitionedQueue[T]) Close() error {
	return q.exchange.Close()
}

func (q *PartitionedQueue[T]) sendBatch(packet external.Packet[T]) error {
	q.mu.Lock()
	partition := q.next[packet.ClientID]
	q.next[packet.ClientID] = (partition + 1) % q.partitions
	q.seqs[packet.ClientID]++
	packet.Sender = q.sender
	packet.Seq = q.seqs[packet.ClientID]
	q.mu.Unlock()
	return q.send(partition, packet)
}

func (q *PartitionedQueue[T]) send(partition int, packet external.Packet[T]) error {
	data, err := packet.Encode()
	if err != nil {
		return err
	}
	return q.exchange.SendTo(PartitionKey(q.name, partition), middleware.Message{Body: string(data)})
}
