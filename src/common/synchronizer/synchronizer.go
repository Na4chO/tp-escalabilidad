package synchronizer

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"

	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/persistence"
)

const syncKey = "sync"

type SyncedCallback func(clientID clientid.ID)
type FinishedCallback func(clientID clientid.ID, total uint32) error

type Output interface {
	Done(clientID clientid.ID) bool
	MarkDone(clientID clientid.ID) error
}

type Synchronizer struct {
	instanceID string
	exchange   middleware.Router
	output     Output
	onSynced   SyncedCallback
	onFinished FinishedCallback
	store      *persistence.Store
	mu         sync.Mutex
	clients    map[clientid.ID]*clientSync
}

func NewSynchronizer(instanceID string, instances int, exchangeName string, stateDir string, connSettings middleware.ConnSettings,
	output Output, onSynced SyncedCallback, onFinished FinishedCallback) (*Synchronizer, error) {
	store, err := persistence.NewStore(stateDir)
	if err != nil {
		return nil, err
	}

	exchange, err := middleware.CreateExchangeMiddleware(exchangeName, []string{syncKey}, connSettings, common.InstanceQueue(exchangeName, instanceID))
	if err != nil {
		return nil, fmt.Errorf("creating sync exchange: %w", err)
	}

	for i := range instances {
		if err := exchange.DeclareBoundQueue(common.InstanceQueue(exchangeName, strconv.Itoa(i)), syncKey); err != nil {
			exchange.Close()
			return nil, fmt.Errorf("declaring sync queues: %w", err)
		}
	}

	s := &Synchronizer{
		instanceID: instanceID,
		exchange:   exchange,
		output:     output,
		onSynced:   onSynced,
		onFinished: onFinished,
		store:      store,
		clients:    map[clientid.ID]*clientSync{},
	}
	if err := s.recover(); err != nil {
		exchange.Close()
		return nil, fmt.Errorf("recovering sync state: %w", err)
	}
	return s, nil
}

func (s *Synchronizer) StartConsuming() error {
	s.resume()
	return common.ConsumePackets(s.exchange, s.handleSync)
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

	if s.output.Done(clientID) {
		return nil
	}
	client := s.client(clientID)
	client.processed += count
	if !client.closing {
		return nil
	}

	return s.sendCount(clientID, client)
}

func (s *Synchronizer) Restore(clientID clientid.ID, processed uint32, sent uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.output.Done(clientID) {
		return
	}
	client := s.client(clientID)
	client.processed = processed
	client.sent = sent
}

func (s *Synchronizer) EndOfData(clientID clientid.ID, total uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.output.Done(clientID) {
		slog.Info("Discarding EOF of a finished client", "client", clientID)
		return nil
	}
	if err := s.record(clientID, fmt.Sprintf("EOF %d", total)); err != nil {
		return err
	}
	return s.sendCount(clientID, s.client(clientID))
}

func (s *Synchronizer) Sent(clientID clientid.ID, count uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.output.Done(clientID) {
		return
	}
	s.client(clientID).sent += count
}

// SetSent is for nodes that compute everything they send for the client at once, when closing it: computing it
// again after a crash sets the same count instead of adding it twice
func (s *Synchronizer) SetSent(clientID clientid.ID, count uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.output.Done(clientID) {
		return
	}
	s.client(clientID).sent = count
}

// Consumed tells whether all the data of the client was processed among the peers. It comes from the recorded counts,
// so it is still known after a crash.
func (s *Synchronizer) Consumed(clientID clientid.ID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	client := s.clients[clientID]
	return client != nil && client.closing && client.consumed()
}

func (s *Synchronizer) Finished(clientID clientid.ID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.output.Done(clientID) {
		return nil
	}
	client := s.client(clientID)
	if err := s.send(clientID, client, inner.PeerCount{Instance: s.instanceID, Count: client.sent, Finished: true}); err != nil {
		return err
	}

	if !client.coordinator {
		return s.cleanup(clientID)
	}
	return nil
}

func (s *Synchronizer) Drop(clientID clientid.ID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.clients, clientID)
	return s.store.Remove(clientID.String())
}

func (s *Synchronizer) handleSync(packet external.Packet[inner.PeerCount], ack func(), _ func()) {
	clientID := packet.ClientID
	var synced bool
	var err error
	s.mu.Lock()
	switch {
	case s.output.Done(clientID):
		slog.Debug("Discarding sync message of a finished client", "client", clientID, "instance", packet.Payload.Instance)
	case packet.Payload.Finished:
		err = s.handleFinished(clientID, packet.Payload)
	default:
		synced, err = s.handleCount(clientID, packet.Total, packet.Payload)
	}
	s.mu.Unlock()
	if err != nil {
		// Ante cualquier error en el manejo en un paquete, se detiene el proceso y se espera a ser reanimado por el Watchdog. Revisar como solucionar esto con NACK
		slog.Error("While persisting sync message, stopping", "client", clientID, "err", err)
		os.Exit(1)
	}
	if synced {
		s.onSynced(clientID)
	}
	ack()
}

func (s *Synchronizer) handleCount(clientID clientid.ID, total uint32, peer inner.PeerCount) (bool, error) {
	client := s.client(clientID)
	wasClosing := client.closing
	if err := s.record(clientID, fmt.Sprintf("PEER %s %d %d", peer.Instance, peer.Count, total)); err != nil {
		return false, err
	}
	if !wasClosing && client.processed > 0 {
		if err := s.sendCount(clientID, client); err != nil {
			slog.Error("While sending count", "client", clientID, "err", err)
		}
	}

	if !client.consumed() || client.synced {
		return false, nil
	}
	client.synced = true
	return true, nil
}

func (s *Synchronizer) handleFinished(clientID clientid.ID, peer inner.PeerCount) error {
	if client := s.clients[clientID]; client == nil || !client.coordinator {
		return nil
	}
	if err := s.record(clientID, fmt.Sprintf("FINISHED %s %d", peer.Instance, peer.Count)); err != nil {
		return err
	}
	return s.checkFinished(clientID)
}

func (s *Synchronizer) checkFinished(clientID clientid.ID) error {
	client := s.clients[clientID]
	if client == nil || !client.coordinator {
		return nil
	}
	total, ok := client.sentTotal()
	if !ok {
		return nil
	}

	if err := s.onFinished(clientID, total); err != nil {
		return err
	}
	return s.cleanup(clientID)
}

func (s *Synchronizer) client(clientID clientid.ID) *clientSync {
	client := s.clients[clientID]
	if client == nil {
		client = newClientSync()
		s.clients[clientID] = client
	}
	return client
}

func (s *Synchronizer) sendCount(clientID clientid.ID, client *clientSync) error {
	return s.send(clientID, client, inner.PeerCount{Instance: s.instanceID, Count: client.processed})
}

func (s *Synchronizer) send(clientID clientid.ID, client *clientSync, payload inner.PeerCount) error {
	data, err := external.Packet[inner.PeerCount]{
		ClientID: clientID,
		Total:    client.total,
		Payload:  payload,
	}.Encode()
	if err != nil {
		return err
	}
	return s.exchange.Send(middleware.Message{Body: string(data)})
}

func (s *Synchronizer) cleanup(clientID clientid.ID) error {
	if err := s.output.MarkDone(clientID); err != nil {
		return err
	}
	delete(s.clients, clientID)
	if err := s.store.Remove(clientID.String()); err != nil {
		slog.Error("While removing sync state", "client", clientID, "err", err)
	}
	return nil
}
