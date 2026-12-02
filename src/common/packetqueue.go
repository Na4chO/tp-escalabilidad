package common

import (
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
)

type PacketQueue[T any] struct {
	mw      middleware.Middleware
	batcher *Batcher[T]
}

func NewPacketQueue[T any](queueName string, settings middleware.ConnSettings, batchSize int) (*PacketQueue[T], error) {
	queue, err := middleware.CreateQueueMiddleware(queueName, settings)
	if err != nil {
		return nil, err
	}
	return newPacketQueue[T](queue, batchSize), nil
}

func newPacketQueue[T any](mw middleware.Middleware, batchSize int) *PacketQueue[T] {
	q := &PacketQueue[T]{mw: mw}
	q.batcher = NewBatcher(batchSize, func(_ string, packet external.Packet[T]) error { return q.Send(packet) })
	return q
}

func (q *PacketQueue[T]) Send(packet external.Packet[T]) error {
	data, err := packet.Encode()
	if err != nil {
		return err
	}
	return q.mw.Send(middleware.Message{Body: string(data)})
}

func (q *PacketQueue[T]) SendData(clientID clientid.ID, item T) error {
	return q.batcher.Add(clientID, "", item)
}

func (q *PacketQueue[T]) SendDataAt(clientID clientid.ID, index uint32, item T) error {
	return q.batcher.SendAt(clientID, "", index, item)
}

func (q *PacketQueue[T]) StartBatch(clientID clientid.ID, sender string, seq uint64) {
	q.batcher.StartBatch(clientID, sender, seq)
}

func (q *PacketQueue[T]) Flush(clientID clientid.ID) error {
	return q.batcher.Flush(clientID)
}

func (q *PacketQueue[T]) Discard(clientID clientid.ID) {
	q.batcher.Discard(clientID)
}

func (q *PacketQueue[T]) SendEOF(clientID clientid.ID, total uint32, payload T) error {
	if err := q.Flush(clientID); err != nil {
		return err
	}
	return q.Send(external.Packet[T]{
		ClientID: clientID,
		IsEof:    true,
		Total:    total,
		Payload:  payload,
	})
}

func (q *PacketQueue[T]) StartConsuming(callback func(packet external.Packet[T], ack func(), nack func())) error {
	return ConsumePackets(q.mw, callback)
}

func (q *PacketQueue[T]) StopConsuming() error {
	return q.mw.StopConsuming()
}

func (q *PacketQueue[T]) Close() error {
	return q.mw.Close()
}
