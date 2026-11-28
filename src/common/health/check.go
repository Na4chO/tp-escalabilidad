package health

import (
	"context"
	"fmt"
	"net"
	"time"
)

// One byte more than the biggest valid message, so a longer datagram is detected (and ignored)
// instead of being silently truncated into something that looks valid
const pongBufferSize = MaxMsgSize + 1

// Check sends PING(seq) to addr and waits up to timeout for a PONG with the same seq,
// returning the PONG's payload (nil if it had none).
// The name is resolved on every call: a dead container has no DNS entry, and a revived
// one may come back with a different IP. Any error (DNS included) is a failed check.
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
		// Late PONGs of a previous PING (other seq) or garbage are ignored
		msg, err := Decode(buf[:n])
		if err == nil && msg.Type == Pong && msg.Seq == seq {
			return msg.Payload, nil
		}
	}
}
