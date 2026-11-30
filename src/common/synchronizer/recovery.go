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
	return s.apply(clientID, event)
}

func (s *Synchronizer) apply(clientID clientid.ID, event string) error {
	var msgType, instance string
	var count, total uint32
	if _, err := fmt.Sscanf(event, "%s", &msgType); err != nil {
		return fmt.Errorf("sync event %q: %w", event, err)
	}

	var err error
	switch msgType {
	case "EOF":
		_, err = fmt.Sscanf(event, "EOF %d", &total)
		s.closing[clientID] = true
		s.totals[clientID] = total
		s.coordinator[clientID] = true
	case "PEER":
		_, err = fmt.Sscanf(event, "PEER %s %d %d", &instance, &count, &total)
		if !s.closing[clientID] {
			s.closing[clientID] = true
			s.totals[clientID] = total
		}
		peerCount(s.peerCounts, clientID)[instance] = count
	case "FINISHED":
		_, err = fmt.Sscanf(event, "FINISHED %s %d", &instance, &count)
		peerCount(s.peerSent, clientID)[instance] = count
	default:
		err = fmt.Errorf("unknown message type %q", msgType)
	}
	if err != nil {
		return fmt.Errorf("sync event %q: %w", event, err)
	}
	return nil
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
		_, records, err := s.store.Load(name)
		if err != nil {
			return err
		}
		for _, event := range records {
			if err := s.apply(clientID, string(event)); err != nil {
				return err
			}
		}
		slog.Info("Sync state recovered", "client", clientID, "coordinator", s.coordinator[clientID],
			"total", s.totals[clientID], "peers", len(s.peerCounts[clientID]), "finished_peers", len(s.peerSent[clientID]))
	}
	return nil
}

func (s *Synchronizer) resume() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for clientID := range s.closing {
		if s.coordinator[clientID] || s.processed[clientID] > 0 {
			if err := s.sendCount(clientID); err != nil {
				slog.Error("While resending count", "client", clientID, "err", err)
			}
		}

		if len(s.peerSent[clientID]) > 0 {
			if err := s.checkFinished(clientID); err != nil {
				slog.Error("While finishing recovered client", "client", clientID, "err", err)
			}
		}
	}
}
