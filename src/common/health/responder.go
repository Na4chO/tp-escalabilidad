package health

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
)

const readBufferSize = 64

func StartResponder(port int) (func() error, error) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: port})
	if err != nil {
		return nil, fmt.Errorf("health: listening on port %d: %w", port, err)
	}

	go respond(conn)
	return conn.Close, nil
}

func StartResponderFromEnv() (func() error, error) {
	port, err := strconv.Atoi(os.Getenv("HEALTH_PORT"))
	if err != nil {
		return nil, errors.New("HEALTH_PORT environment variable is required and must be a number")
	}
	return StartResponder(port)
}

func respond(conn *net.UDPConn) {
	buf := make([]byte, readBufferSize)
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
		if err != nil || msg.Type != Ping {
			continue
		}

		pong := Message{Type: Pong, Seq: msg.Seq}
		if _, err := conn.WriteToUDP(pong.Encode(), addr); err != nil {
			slog.Warn("health: write failed", "to", addr, "err", err)
		}
	}
}
