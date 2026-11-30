package synchronizer

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/persistence"
)

const syncKey = "sync"

type SyncedCallback func(clientID clientid.ID)
type FinishedCallback func(clientID clientid.ID, total uint32) error

type Synchronizer struct {
	instanceID  string
	exchange    middleware.Router
	onSynced    SyncedCallback
	onFinished  FinishedCallback
	store       *persistence.Store
	mu          sync.Mutex
	processed   map[clientid.ID]uint32
	sent        map[clientid.ID]uint32
	closing     map[clientid.ID]bool
	totals      map[clientid.ID]uint32
	coordinator map[clientid.ID]bool
	peerCounts  map[clientid.ID]map[string]uint32
	peerSent    map[clientid.ID]map[string]uint32
}

func NewSynchronizer(instanceID string, instances int, exchangeName string, stateDir string, connSettings middleware.ConnSettings,
	onSynced SyncedCallback, onFinished FinishedCallback) (*Synchronizer, error) {
	store, err := persistence.NewStore(filepath.Join(stateDir, exchangeName))
	if err != nil {
		return nil, err
	}
	for i := range instances {
		queue := syncQueue(exchangeName, strconv.Itoa(i))
		if err := middleware.DeclareQueue(exchangeName, queue, []string{syncKey}, connSettings); err != nil {
			return nil, fmt.Errorf("declaring sync queue %s: %w", queue, err)
		}
	}
	exchange, err := middleware.CreateExchangeMiddleware(exchangeName, syncQueue(exchangeName, instanceID), []string{syncKey}, connSettings)
	if err != nil {
		return nil, fmt.Errorf("creating sync exchange: %w", err)
	}

	s := &Synchronizer{
		instanceID:  instanceID,
		exchange:    exchange,
		onSynced:    onSynced,
		onFinished:  onFinished,
		store:       store,
		processed:   map[clientid.ID]uint32{},
		sent:        map[clientid.ID]uint32{},
		closing:     map[clientid.ID]bool{},
		totals:      map[clientid.ID]uint32{},
		coordinator: map[clientid.ID]bool{},
		peerCounts:  map[clientid.ID]map[string]uint32{},
		peerSent:    map[clientid.ID]map[string]uint32{},
	}
	if err := s.recover(); err != nil {
		exchange.Close()
		return nil, fmt.Errorf("recovering sync state: %w", err)
	}
	return s, nil
}

func syncQueue(exchangeName string, instanceID string) string {
	return exchangeName + "_" + instanceID
}

func (s *Synchronizer) StartConsuming() error {
	s.resume()
	return s.exchange.StartConsuming(s.handleSync)
}

func (s *Synchronizer) StopConsuming() error {
	return s.exchange.StopConsuming()
}

func (s *Synchronizer) Close() error {
	return s.exchange.Close()
}

func (s *Synchronizer) Processed(clientID clientid.ID, count uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.processed[clientID] += count
	if !s.closing[clientID] {
		return nil
	}

	return s.sendCount(clientID)
}

func (s *Synchronizer) Restore(clientID clientid.ID, processed uint32, sent uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.processed[clientID] = processed
	s.sent[clientID] = sent
}

func (s *Synchronizer) EndOfData(clientID clientid.ID, total uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.record(clientID, fmt.Sprintf("EOF %d", total)); err != nil {
		return err
	}
	return s.sendCount(clientID)
}

func (s *Synchronizer) Sent(clientID clientid.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sent[clientID]++
}

func (s *Synchronizer) Finished(clientID clientid.ID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.send(clientID, inner.PeerCount{Instance: s.instanceID, Count: s.sent[clientID], Finished: true})
	if !s.coordinator[clientID] {
		s.cleanup(clientID)
	}
	return err
}

func (s *Synchronizer) handleSync(msg middleware.Message, ack func(), nack func()) {
	packet, err := external.DecodePacket[inner.PeerCount]([]byte(msg.Body))
	if err != nil {
		slog.Error("Discarding sync message", "err", err)
		nack()
		return
	}

	s.mu.Lock()
	if packet.Payload.Finished {
		err = s.handleFinished(packet.ClientID, packet.Payload)
	} else {
		err = s.handleCount(packet.ClientID, packet.Total, packet.Payload)
	}
	s.mu.Unlock()
	if err != nil {
		// Ante cualquier error en el manejo en un paquete, se detiene el proceso y se espera a ser reanimado por el Watchdog. Revisar como solucionar esto con NACK
		slog.Error("While persisting sync message, stopping", "client", packet.ClientID, "err", err)
		os.Exit(1)
	}
	ack()
}

func (s *Synchronizer) handleCount(clientID clientid.ID, total uint32, peer inner.PeerCount) error {
	wasClosing := s.closing[clientID]
	if err := s.record(clientID, fmt.Sprintf("PEER %s %d %d", peer.Instance, peer.Count, total)); err != nil {
		return err
	}
	if !wasClosing && s.processed[clientID] > 0 {
		if err := s.sendCount(clientID); err != nil {
			slog.Error("While sending count", "client", clientID, "err", err)
		}
	}

	if s.isConsumed(clientID) {
		go s.onSynced(clientID)
	}
	return nil
}

func (s *Synchronizer) handleFinished(clientID clientid.ID, peer inner.PeerCount) error {
	if !s.coordinator[clientID] {
		return nil
	}
	if err := s.record(clientID, fmt.Sprintf("FINISHED %s %d", peer.Instance, peer.Count)); err != nil {
		return err
	}
	return s.checkFinished(clientID)
}

func (s *Synchronizer) checkFinished(clientID clientid.ID) error {
	if !s.coordinator[clientID] {
		return nil
	}

	var total uint32
	for instance := range s.peerCounts[clientID] {
		sent, ok := s.peerSent[clientID][instance]
		if !ok {
			return nil
		}
		total += sent
	}

	if err := s.onFinished(clientID, total); err != nil {
		return err
	}
	s.cleanup(clientID)
	return nil
}

func (s *Synchronizer) isConsumed(clientID clientid.ID) bool {
	var consumed uint32
	for _, count := range s.peerCounts[clientID] {
		consumed += count
	}
	return consumed == s.totals[clientID]
}

func (s *Synchronizer) sendCount(clientID clientid.ID) error {
	return s.send(clientID, inner.PeerCount{Instance: s.instanceID, Count: s.processed[clientID]})
}

func (s *Synchronizer) send(clientID clientid.ID, payload inner.PeerCount) error {
	data, err := external.Packet[inner.PeerCount]{
		ClientID: clientID,
		Total:    s.totals[clientID],
		Payload:  payload,
	}.Encode()
	if err != nil {
		return err
	}
	return s.exchange.Send(middleware.Message{Body: string(data)})
}

func (s *Synchronizer) cleanup(clientID clientid.ID) {
	delete(s.processed, clientID)
	delete(s.sent, clientID)
	delete(s.closing, clientID)
	delete(s.totals, clientID)
	delete(s.coordinator, clientID)
	delete(s.peerCounts, clientID)
	delete(s.peerSent, clientID)
	if err := s.store.Remove(clientID.String()); err != nil {
		slog.Error("While removing sync state", "client", clientID, "err", err)
	}
}

func peerCount(counts map[clientid.ID]map[string]uint32, clientID clientid.ID) map[string]uint32 {
	if counts[clientID] == nil {
		counts[clientID] = map[string]uint32{}
	}
	return counts[clientID]
}
