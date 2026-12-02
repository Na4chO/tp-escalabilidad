package topaggregator

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/top_aggregator/config"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/persistence"
)

const (
	eofSender     = "eof"
	resultsOutput = "queryResult"
)

type TopAggregator struct {
	running            atomic.Bool
	topSize            int
	sender             string
	clients            *persistence.ClientStates[topState]
	partialTopExchange middleware.Router
	resultQueue        *common.PacketQueue[inner.QueryResult]
}

func NewTopAggregator(cfg *config.Config) (*TopAggregator, error) {
	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}

	clients, err := persistence.NewClientStates[topState](cfg.ClientsStateDir, cfg.SnapshotInterval, []string{resultsOutput})
	if err != nil {
		return nil, err
	}

	inputKey := common.PartitionKey(common.ExchangePartialTops, cfg.ID)
	partialTopExchange, err := middleware.CreateExchangeMiddleware(common.ExchangePartialTops, []string{inputKey}, connSettings, inputKey)
	if err != nil {
		return nil, err
	}

	resultQueue, err := common.NewPacketQueue[inner.QueryResult](common.QueueQueryResult, connSettings, common.ResultsBatchSize)
	if err != nil {
		partialTopExchange.Close()
		return nil, err
	}

	ta := &TopAggregator{
		topSize:            cfg.TopSize,
		sender:             "top_aggregator_" + strconv.Itoa(cfg.ID),
		clients:            clients,
		partialTopExchange: partialTopExchange,
		resultQueue:        resultQueue,
	}

	err = ta.clients.Recover(func(clientID clientid.ID, state topState) {
		slog.Info("Client state recovered", "client", clientID, "received", state.Received,
			"expected", state.Expected, "eof", state.HasEOF)
	})
	if err != nil {
		_ = ta.closeMiddlewares()
		return nil, fmt.Errorf("recovering state: %w", err)
	}

	ta.running.Store(true)
	return ta, nil
}

func (ta *TopAggregator) Run() error {
	go ta.handleSignals()

	err := errors.Join(
		common.ConsumePackets(ta.partialTopExchange, ta.handlePartialTopPacket),
		ta.closeMiddlewares(),
	)

	if ta.running.Load() {
		return err
	}

	return nil
}

func (ta *TopAggregator) handleSignals() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	slog.Info("SIGTERM signal received")
	ta.running.Store(false)
	_ = ta.partialTopExchange.StopConsuming()
}

func (ta *TopAggregator) closeMiddlewares() error {
	return errors.Join(
		ta.partialTopExchange.StopConsuming(),
		ta.partialTopExchange.Close(),
		ta.resultQueue.Close(),
	)
}

func (ta *TopAggregator) handlePartialTopPacket(packet external.Packet[inner.PartialTop], ack func(), _ func()) {
	if packet.IsTerminate {
		if err := ta.handleTerminate(packet.ClientID); err != nil {
			slog.Error("While terminating client, stopping", "client", packet.ClientID, "err", err)
			os.Exit(1)
		}
		ack()
		return
	}

	var err error
	if packet.IsEof {
		err = ta.handleEOFPacket(packet)
	} else {
		err = ta.handleDataPacket(packet)
	}
	if err != nil {
		slog.Error("While handling packet, stopping", "client", packet.ClientID, "err", err)
		os.Exit(1)
	}

	if err := ta.finishIfComplete(packet.ClientID); err != nil {
		slog.Error("While finishing client, stopping", "client", packet.ClientID, "err", err)
		os.Exit(1)
	}
	ack()
}

func (ta *TopAggregator) handleTerminate(clientID clientid.ID) error {
	if ta.clients.Terminated(clientID) {
		slog.Debug("Discarding TERMINATE of a terminated client", "client", clientID)
		return nil
	}
	ta.resultQueue.Discard(clientID)
	if err := ta.clients.Terminate(clientID); err != nil {
		return err
	}
	slog.Info("Client terminated", "client", clientID)
	return nil
}

func (ta *TopAggregator) handleDataPacket(packet external.Packet[inner.PartialTop]) error {
	clientID := packet.ClientID
	if ta.clients.Seen(clientID, packet.Sender, packet.Seq, packet.Index) {
		slog.Info("Discarding duplicated batch", "client", clientID, "sender", packet.Sender, "seq", packet.Seq)
		return nil
	}

	var record topRecord
	ta.clients.View(clientID, func(state topState) { record = state.merge(packet.Items, ta.topSize) })
	return ta.commit(clientID, packet.Sender, packet.Seq, packet.Index, record)
}

func (ta *TopAggregator) handleEOFPacket(packet external.Packet[inner.PartialTop]) error {
	clientID := packet.ClientID
	if ta.clients.Seen(clientID, eofSender, 0, 0) {
		slog.Info("Discarding duplicated EOF", "client", clientID)
		return nil
	}
	return ta.commit(clientID, eofSender, 0, 0, topRecord{EOF: true, Total: packet.Total})
}

func (ta *TopAggregator) commit(clientID clientid.ID, sender string, seq uint64, index uint32, record topRecord) error {
	data, err := record.Encode()
	if err != nil {
		return err
	}
	return ta.clients.Commit(clientID, sender, seq, index, data)
}

func (ta *TopAggregator) finishIfComplete(clientID clientid.ID) error {
	var top []inner.WordCount
	var complete bool
	ta.clients.View(clientID, func(state topState) {
		top = state.Top
		complete = state.complete()
	})
	if !complete {
		return nil
	}

	ta.resultQueue.StartBatch(clientID, ta.sender, ta.clients.NextSeq(clientID))
	if err := ta.resultQueue.SendData(clientID, inner.QueryResult{QueryType: inner.QueryTopWords, TopWords: top}); err != nil {
		return fmt.Errorf("sending top: %w", err)
	}
	if err := ta.resultQueue.SendEOF(clientID, 1, inner.QueryResult{QueryType: inner.QueryTopWords}); err != nil {
		return fmt.Errorf("sending top EOF: %w", err)
	}
	if err := ta.clients.MarkDone(clientID, resultsOutput); err != nil {
		return fmt.Errorf("removing client state: %w", err)
	}
	slog.Info("Client finished", "client", clientID, "words", len(top))
	return nil
}
