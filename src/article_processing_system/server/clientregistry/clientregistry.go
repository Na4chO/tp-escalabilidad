package clientregistry

import (
	"net"
	"sync"
	"time"

	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
)

type ClientState struct {
	Conn         net.Conn
	Results      *common.PacketQueue[inner.QueryResult]
	LastActivity time.Time
	SentEOF      bool
}

type ClientRegistry struct {
	mutex   sync.Mutex
	clients map[clientid.ID]ClientState
	nextID  uint32
}

func NewClientRegistry() *ClientRegistry {
	return &ClientRegistry{clients: make(map[clientid.ID]ClientState)}
}

func (registry *ClientRegistry) NewID(serverID string) clientid.ID {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	registry.nextID++
	return clientid.ID{Server: serverID, Seq: registry.nextID}
}

func (registry *ClientRegistry) Add(id clientid.ID, client ClientState) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	client.LastActivity = time.Now()
	registry.clients[id] = client
}

func (registry *ClientRegistry) Remove(id clientid.ID) (ClientState, bool) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	client, ok := registry.clients[id]
	delete(registry.clients, id)
	return client, ok
}

func (registry *ClientRegistry) Get(id clientid.ID) (ClientState, bool) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	client, ok := registry.clients[id]
	return client, ok
}

func (registry *ClientRegistry) RefreshTimer(id clientid.ID) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	if client, ok := registry.clients[id]; ok {
		client.LastActivity = time.Now()
		registry.clients[id] = client
	}
}

func (registry *ClientRegistry) MarkEOF(id clientid.ID) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	if client, ok := registry.clients[id]; ok {
		client.SentEOF = true
		registry.clients[id] = client
	}
}

func (registry *ClientRegistry) Inactive(timeout time.Duration) []clientid.ID {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	var inactive []clientid.ID
	for id, client := range registry.clients {
		if !client.SentEOF && time.Since(client.LastActivity) > timeout {
			inactive = append(inactive, id)
		}
	}
	return inactive
}

func (registry *ClientRegistry) WithLock(action func(clients map[clientid.ID]ClientState)) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	action(registry.clients)
}
