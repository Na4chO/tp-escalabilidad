package health

import (
	"context"
	"fmt"
	"net"
	"time"
)

// Check sends PING(seq) to addr and waits up to timeout for a PONG with the same seq.
// The name is resolved on every call: a dead container has no DNS entry, and a revived
// one may come back with a different IP. Any error (DNS included) is a failed check.
func Check(addr string, seq uint32, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "udp", addr)
	if err != nil {
		return fmt.Errorf("dialing %s: %w", addr, err)
	}
	defer conn.Close()

	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return err
	}

	if _, err := conn.Write(Message{Type: Ping, Seq: seq}.Encode()); err != nil {
		return fmt.Errorf("sending ping: %w", err)
	}

	buf := make([]byte, readBufferSize)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return fmt.Errorf("waiting pong: %w", err)
		}
		// Late PONGs of a previous PING (other seq) or garbage are ignored
		msg, err := Decode(buf[:n])
		if err == nil && msg.Type == Pong && msg.Seq == seq {
			return nil
		}
	}
}
