package persistence

import clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"

type Output[S State[S]] struct {
	clients *ClientStates[S]
	name    string
}

func (o Output[S]) Done(clientID clientid.ID) bool {
	o.clients.mu.Lock()
	defer o.clients.mu.Unlock()
	return o.clients.finished.has(clientID, o.name)
}

func (o Output[S]) MarkDone(clientID clientid.ID) error {
	return o.clients.MarkDone(clientID, o.name)
}
