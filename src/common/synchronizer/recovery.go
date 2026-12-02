package synchronizer

import (
	"fmt"
	"log/slog"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
)

func (s *Synchronizer) record(clientID clientid.ID, event string) error {
	if err := s.store.Append(clientID.String(), []byte(event)); err != nil {
		return err
	}
	return s.client(clientID).apply(event)
}

func (s *Synchronizer) recover() error {
	clients, err := s.store.Clients()
	if err != nil {
		return err
	}
	for _, name := range clients {
		clientID, err := clientid.Parse(name)
		if err != nil {
			return err
		}
		if s.output.Done(clientID) {
			if err := s.store.Remove(name); err != nil {
				return fmt.Errorf("removing finished client %s: %w", name, err)
			}
			continue
		}
		_, records, err := s.store.Load(name)
		if err != nil {
			return err
		}
		client := s.client(clientID)
		for _, event := range records {
			if err := client.apply(string(event)); err != nil {
				return err
			}
		}
		slog.Info("Sync state recovered", "client", clientID, "coordinator", client.coordinator,
			"total", client.total, "peers", len(client.peerCounts), "finished_peers", len(client.peerSent))
	}
	return nil
}

func (s *Synchronizer) resume() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for clientID, client := range s.clients {
		if !client.closing {
			continue
		}
		if client.coordinator || client.processed > 0 {
			if err := s.sendCount(clientID, client); err != nil {
				slog.Error("While resending count", "client", clientID, "err", err)
			}
		}

		if len(client.peerSent) > 0 {
			if err := s.checkFinished(clientID); err != nil {
				slog.Error("While finishing recovered client", "client", clientID, "err", err)
			}
		}
	}
}
