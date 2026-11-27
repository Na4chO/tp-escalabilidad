package health

import (
	"encoding/binary"
	"fmt"
)

type MsgType byte

const (
	Ping MsgType = iota + 1
	Pong
)

const MsgSize = 5

type Message struct {
	Type MsgType
	Seq  uint32
}

func (m Message) Encode() []byte {
	buf := make([]byte, MsgSize)
	buf[0] = byte(m.Type)
	binary.BigEndian.PutUint32(buf[1:5], m.Seq)
	return buf
}

func Decode(data []byte) (Message, error) {
	if len(data) != MsgSize {
		return Message{}, fmt.Errorf("health: expected %d bytes, got %d", MsgSize, len(data))
	}
	return Message{
		Type: MsgType(data[0]),
		Seq:  binary.BigEndian.Uint32(data[1:5]),
	}, nil
}
