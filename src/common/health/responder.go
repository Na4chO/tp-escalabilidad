package health

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
)

const pingBufferSize = MsgSize + 1

type Payload func() []byte

func StartResponder(port int) (func() error, error) {
	return StartResponderWithPayload(port, nil)
}

func StartResponderWithPayload(port int, payload Payload) (func() error, error) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: port})
	if err != nil {
		return nil, fmt.Errorf("health: listening on port %d: %w", port, err)
	}

	go respond(conn, payload)
	return conn.Close, nil
}

func StartResponderFromEnv() (func() error, error) {
	port, err := strconv.Atoi(os.Getenv("HEALTH_PORT"))
	if err != nil {
		return nil, errors.New("HEALTH_PORT environment variable is required and must be a number")
	}
	return StartResponder(port)
}

func respond(conn *net.UDPConn, payload Payload) {
	buf := make([]byte, pingBufferSize)
	for {
		n, addr, err := conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			slog.Warn("health: read failed", "err", err)
			continue
		}

		msg, err := Decode(buf[:n])
		if err != nil || msg.Type != Ping || n != MsgSize {
			continue
		}

		pong := Message{Type: Pong, Seq: msg.Seq}
		if payload != nil {
			if data := payload(); len(data) <= MaxPayloadSize {
				pong.Payload = data
			} else {
				slog.Warn("health: payload too long, sending PONG without it", "size", len(data))
			}
		}
		if _, err := conn.WriteToUDP(pong.Encode(), addr); err != nil {
			slog.Warn("health: write failed", "to", addr, "err", err)
		}
	}
}
