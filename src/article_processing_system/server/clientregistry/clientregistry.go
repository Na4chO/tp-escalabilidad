package clientregistry

import (
	"net"
	"sync"

	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
)

type ClientState struct {
	Conn    net.Conn
	Results *common.PacketQueue[inner.QueryResult]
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

func (registry *ClientRegistry) WithLock(action func(clients map[clientid.ID]ClientState)) {
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	action(registry.clients)
}
