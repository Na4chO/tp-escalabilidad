package health

import (
	"context"
	"fmt"
	"net"
	"time"
)

const pongBufferSize = MaxMsgSize + 1

func Check(addr string, seq uint32, timeout time.Duration) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "udp", addr)
	if err != nil {
		return nil, fmt.Errorf("dialing %s: %w", addr, err)
	}
	defer func() { _ = conn.Close() }()

	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, err
	}

	if _, err := conn.Write(Message{Type: Ping, Seq: seq}.Encode()); err != nil {
		return nil, fmt.Errorf("sending ping: %w", err)
	}

	buf := make([]byte, pongBufferSize)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return nil, fmt.Errorf("waiting pong: %w", err)
		}
		msg, err := Decode(buf[:n])
		if err == nil && msg.Type == Pong && msg.Seq == seq {
			return msg.Payload, nil
		}
	}
}
