package health

import (
	"encoding/binary"
	"fmt"
	"slices"
)

type MsgType byte

const (
	Ping MsgType = iota + 1
	Pong
)

// | type (1B) | seq (4B) | payload (0...MaxPayloadSize) |
const (
	MsgSize        = 5
	MaxMsgSize     = 1400
	MaxPayloadSize = MaxMsgSize - MsgSize
)

type Message struct {
	Type    MsgType
	Seq     uint32
	Payload []byte
}

func (m Message) Encode() []byte {
	buf := make([]byte, MsgSize, MsgSize+len(m.Payload))
	buf[0] = byte(m.Type)
	binary.BigEndian.PutUint32(buf[1:5], m.Seq)
	return append(buf, m.Payload...)
}

func Decode(data []byte) (Message, error) {
	if len(data) < MsgSize || len(data) > MaxMsgSize {
		return Message{}, fmt.Errorf("health: expected %d to %d bytes, got %d", MsgSize, MaxMsgSize, len(data))
	}
	msg := Message{
		Type: MsgType(data[0]),
		Seq:  binary.BigEndian.Uint32(data[1:5]),
	}
	if len(data) > MsgSize {
		msg.Payload = slices.Clone(data[MsgSize:])
	}
	return msg, nil
}
