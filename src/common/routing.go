package common

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
)

func PartitionKey(prefix string, partition int) string {
	return fmt.Sprintf("%s_%d", prefix, partition)
}

func InstanceQueue(exchange string, instanceID string) string {
	return fmt.Sprintf("%s_%s", exchange, instanceID)
}

func PartitionKeys(prefix string, partitions int) []string {
	keys := make([]string, 0, max(partitions, 0))
	for partition := range partitions {
		keys = append(keys, PartitionKey(prefix, partition))
	}
	return keys
}

func DeclarePartitionQueues(exchange middleware.Router, prefix string, partitions int) error {
	for _, key := range PartitionKeys(prefix, partitions) {
		if err := exchange.DeclareBoundQueue(key, key); err != nil {
			return fmt.Errorf("declaring partition queue %s: %w", key, err)
		}
	}
	return nil
}

// OwnsClient tells whether the clients routed with ClientPartition come to the given partition
func OwnsClient(partition int, partitions int) func(clientid.ID) bool {
	return func(clientID clientid.ID) bool { return ClientPartition(clientID, partitions) == partition }
}

// ClientKey routes the packets of a client to its own queue
func ClientKey(clientID clientid.ID) string {
	return clientID.String()
}

func ClientPartition(clientID clientid.ID, partitions int) int {
	if partitions < 1 {
		return 0
	}
	h := fnv.New64a()
	writeClientID(h, clientID)
	return int(h.Sum64() % uint64(partitions))
}

func ClientWordPartition(clientID clientid.ID, word string, partitions int) int {
	if partitions < 1 {
		return 0
	}

	h := fnv.New64a()
	writeClientID(h, clientID)
	_, _ = h.Write([]byte{1})
	_, _ = h.Write([]byte(word))
	return int(h.Sum64() % uint64(partitions))
}

func writeClientID(h interface{ Write([]byte) (int, error) }, clientID clientid.ID) {
	_, _ = h.Write([]byte(clientID.Server))
	_, _ = h.Write([]byte{0})

	var seq [4]byte
	binary.BigEndian.PutUint32(seq[:], clientID.Seq)
	_, _ = h.Write(seq[:])
}
