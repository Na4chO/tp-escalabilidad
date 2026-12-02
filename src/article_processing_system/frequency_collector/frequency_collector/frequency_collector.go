package frequencycollector

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/frequency_collector/config"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/persistence"
	"github.com/Na4chO/tp-escalabilidad/common/synchronizer"
)

type FrequencyCollector struct {
	topSize             int
	topAggregatorAmount int
	wordsExchange       middleware.Router
	partialTopsExchange middleware.Router
	resultQueue         *common.PacketQueue[inner.QueryResult]
	partialTopSync      *synchronizer.Synchronizer
	resultsSync         *synchronizer.Synchronizer

	sender  string
	clients *persistence.ClientStates[freqState]
}

func NewFrequencyCollector(cfg *config.Config) (*FrequencyCollector, error) {
	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}

	clients, err := persistence.NewClientStates[freqState](cfg.ClientsStateDir, cfg.SnapshotInterval,
		[]string{syncPartialTops.String(), syncResults.String()})
	if err != nil {
		return nil, err
	}

	wordsKey := common.PartitionKey(common.ExchangeAbstractWords, cfg.ID)
	wordsExchange, err := middleware.CreateExchangeMiddleware(common.ExchangeAbstractWords, []string{wordsKey}, connSettings, wordsKey)
	if err != nil {
		return nil, err
	}

	partialTopsExchange, err := middleware.CreateExchangeMiddleware(common.ExchangePartialTops, nil, connSettings, "")
	if err != nil {
		wordsExchange.Close()
		return nil, err
	}
	if err := common.DeclarePartitionQueues(partialTopsExchange, common.ExchangePartialTops, cfg.TopAggregatorAmount); err != nil {
		partialTopsExchange.Close()
		wordsExchange.Close()
		return nil, err
	}

	resultQueue, err := common.NewPacketQueue[inner.QueryResult](common.QueueQueryResult, connSettings, common.ResultsBatchSize)
	if err != nil {
		partialTopsExchange.Close()
		wordsExchange.Close()
		return nil, err
	}

	fc := &FrequencyCollector{
		topSize:             cfg.TopSize,
		topAggregatorAmount: cfg.TopAggregatorAmount,
		wordsExchange:       wordsExchange,
		partialTopsExchange: partialTopsExchange,
		resultQueue:         resultQueue,
		sender:              "frequency_collector_" + strconv.Itoa(cfg.ID),
		clients:             clients,
	}

	instanceID := strconv.Itoa(cfg.ID)

	fc.partialTopSync, err = fc.createSynchronizer(instanceID, cfg, partialTopsSyncExchange, cfg.PartialTopsSyncStateDir, syncPartialTops, connSettings)
	if err != nil {
		_ = fc.Close()
		return nil, fmt.Errorf("creating partial tops synchronizer: %w", err)
	}

	fc.resultsSync, err = fc.createSynchronizer(instanceID, cfg, resultsSyncExchange, cfg.ResultsSyncStateDir, syncResults, connSettings)
	if err != nil {
		_ = fc.Close()
		return nil, fmt.Errorf("creating results synchronizer: %w", err)
	}

	err = fc.clients.Recover(func(clientID clientid.ID, state freqState) {
		fc.resultsSync.Restore(clientID, state.Processed, state.Results)
		fc.partialTopSync.Restore(clientID, state.Processed, 0)
		slog.Info("Client state recovered", "client", clientID, "processed", state.Processed,
			"results", state.Results, "words", len(state.Words))
	})
	if err != nil {
		_ = fc.Close()
		return nil, fmt.Errorf("recovering state: %w", err)
	}

	return fc, nil
}

func (fc *FrequencyCollector) createSynchronizer(instanceID string, cfg *config.Config, exchangeName string, stateDir string, target syncTarget, connSettings middleware.ConnSettings) (*synchronizer.Synchronizer, error) {
	return synchronizer.NewSynchronizer(
		instanceID,
		cfg.Instances,
		exchangeName,
		stateDir,
		connSettings,
		fc.clients.Output(target.String()),
		func(clientID clientid.ID) { fc.onSynced(clientID, target) },
		func(clientID clientid.ID, total uint32) error { return fc.onFinished(clientID, target, total) },
	)
}

func (fc *FrequencyCollector) Run() error {
	go fc.handleSignals()

	errs := make(chan error, 3)
	go func() { errs <- common.ConsumePackets(fc.wordsExchange, fc.handleAbstractWordsPacket) }()
	go func() { errs <- fc.partialTopSync.StartConsuming() }()
	go func() { errs <- fc.resultsSync.StartConsuming() }()

	var firstErr error
	for range 3 {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
			fc.Stop()
		}
	}

	return errors.Join(firstErr, fc.Close())
}

func (fc *FrequencyCollector) Stop() {
	if fc.wordsExchange != nil {
		_ = fc.wordsExchange.StopConsuming()
	}
	if fc.partialTopSync != nil {
		_ = fc.partialTopSync.StopConsuming()
	}
	if fc.resultsSync != nil {
		_ = fc.resultsSync.StopConsuming()
	}
}

func (fc *FrequencyCollector) Close() error {
	var errs []error
	if fc.wordsExchange != nil {
		errs = append(errs, fc.wordsExchange.Close())
	}
	if fc.partialTopsExchange != nil {
		errs = append(errs, fc.partialTopsExchange.Close())
	}
	if fc.resultQueue != nil {
		errs = append(errs, fc.resultQueue.Close())
	}
	if fc.partialTopSync != nil {
		errs = append(errs, fc.partialTopSync.Close())
	}
	if fc.resultsSync != nil {
		errs = append(errs, fc.resultsSync.Close())
	}
	return errors.Join(errs...)
}

func (fc *FrequencyCollector) handleAbstractWordsPacket(packet external.Packet[inner.AbstractWords], ack func(), _ func()) {
	var err error
	switch {
	case packet.IsTerminate:
		err = fc.handleTerminate(packet.ClientID)
	case packet.IsEof:
		err = fc.handleEOFPacket(packet)
	default:
		err = fc.handleAbstractWords(packet)
	}
	if err != nil {
		slog.Error("While handling packet, stopping", "client", packet.ClientID, "err", err)
		os.Exit(1)
	}
	ack()
}

func (fc *FrequencyCollector) handleSignals() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	slog.Info("SIGTERM signal received")
	fc.Stop()
}

func (fc *FrequencyCollector) handleAbstractWords(packet external.Packet[inner.AbstractWords]) error {
	clientID := packet.ClientID
	if fc.clients.Seen(clientID, packet.Sender, packet.Seq, packet.Index) {
		slog.Info("Discarding duplicated batch", "client", clientID, "sender", packet.Sender, "seq", packet.Seq)
		return nil
	}

	fc.resultQueue.StartBatch(clientID, fc.sender, fc.clients.NextSeq(clientID))

	var intersections [][]string
	fc.clients.View(clientID, func(state freqState) { intersections = state.intersections(packet.Items) })

	var results uint32
	for _, words := range intersections {
		if len(words) == 0 {
			continue
		}
		if err := fc.sendIntersections(clientID, words); err != nil {
			return err
		}
		results++
	}

	if err := fc.resultQueue.Flush(clientID); err != nil {
		return err
	}
	record, err := batchRecord{Items: packet.Items, Results: results}.Encode()
	if err != nil {
		return err
	}
	if err := fc.clients.Commit(clientID, packet.Sender, packet.Seq, packet.Index, record); err != nil {
		return err
	}
	fc.resultsSync.Sent(clientID, results)
	return fc.markProcessed(clientID, uint32(len(packet.Items)))
}

func (fc *FrequencyCollector) handleTerminate(clientID clientid.ID) error {
	if fc.clients.Terminated(clientID) {
		slog.Debug("Discarding TERMINATE of a terminated client", "client", clientID)
		return nil
	}
	fc.resultQueue.Discard(clientID)
	if err := common.BroadcastTerminate(fc.partialTopsExchange, common.ExchangePartialTops, fc.topAggregatorAmount, clientID); err != nil {
		return fmt.Errorf("passing TERMINATE on to partial tops: %w", err)
	}
	if err := fc.clients.Terminate(clientID); err != nil {
		return err
	}
	if err := errors.Join(fc.partialTopSync.Drop(clientID), fc.resultsSync.Drop(clientID)); err != nil {
		return err
	}
	slog.Info("Client terminated", "client", clientID)
	return nil
}

func (fc *FrequencyCollector) handleEOFPacket(packet external.Packet[inner.AbstractWords]) error {
	return errors.Join(
		fc.partialTopSync.EndOfData(packet.ClientID, packet.Total),
		fc.resultsSync.EndOfData(packet.ClientID, packet.Total),
	)
}
