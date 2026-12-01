package common

import (
	"log/slog"

	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
)

func ConsumePackets[T any](mw middleware.Middleware, handle func(packet external.Packet[T], ack func(), nack func())) error {
	return mw.StartConsuming(func(msg middleware.Message, ack func(), nack func()) {
		packet, err := external.DecodePacket[T]([]byte(msg.Body))
		if err != nil {
			slog.Error("Discarding undecodable message", "err", err)
			ack()
			return
		}
		handle(packet, ack, nack)
	})
}
