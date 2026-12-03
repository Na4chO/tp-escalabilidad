package persistence

import clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"

// Output is the part of the list of one output of the node, for the synchronizer that closes it
type Output[S State[S]] struct {
	clients *ClientStates[S]
	name    string
}

// Done tells whether the output already finished the client
func (o Output[S]) Done(clientID clientid.ID) bool {
	o.clients.mu.Lock()
	defer o.clients.mu.Unlock()
	return o.clients.finished.has(clientID, o.name)
}

// MarkDone persists that the output finished the client. If it was the last output of the client, its state is
// removed. Calling it again only removes what a crash left.
func (o Output[S]) MarkDone(clientID clientid.ID) error {
	return o.clients.MarkDone(clientID, o.name)
}
