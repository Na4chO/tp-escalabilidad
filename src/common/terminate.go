package common

import (
	"errors"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
)

func SendTerminate(exchange middleware.Router, key string, clientID clientid.ID) error {
	data, err := external.Packet[struct{}]{ClientID: clientID, IsTerminate: true}.Encode()
	if err != nil {
		return err
	}
	return exchange.SendTo(key, middleware.Message{Body: string(data)})
}

func BroadcastTerminate(exchange middleware.Router, prefix string, partitions int, clientID clientid.ID) error {
	var err error
	for _, key := range PartitionKeys(prefix, partitions) {
		err = errors.Join(err, SendTerminate(exchange, key, clientID))
	}
	return err
}
