package election

import (
	"encoding/binary"
	"fmt"
)

type MsgType byte

const (
	Election MsgType = iota + 1
	Answer
	Coordinator
	WhoIsLeader
)

const MsgSize = 6

type Message struct {
	Type  MsgType
	From  uint8
	Round uint32
}

func (m Message) Encode() []byte {
	buf := make([]byte, MsgSize)
	buf[0] = byte(m.Type)
	buf[1] = m.From
	binary.BigEndian.PutUint32(buf[2:6], m.Epoch)
	return buf
}

func Decode(data []byte) (Message, error) {
	if len(data) != MsgSize {
		return Message{}, fmt.Errorf("election: expected %d bytes, got %d", MsgSize, len(data))
	}
	msg := Message{
		Type:  MsgType(data[0]),
		From:  data[1],
		Round: binary.BigEndian.Uint32(data[2:6]),
	}
	if msg.Type < Election || msg.Type > WhoIsLeader {
		return Message{}, fmt.Errorf("election: unknown message type %d", msg.Type)
	}
	return msg, nil
}
