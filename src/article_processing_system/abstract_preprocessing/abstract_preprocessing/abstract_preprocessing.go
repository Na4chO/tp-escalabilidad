package abstractpreprocessing

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/abstract_preprocessing/config"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/synchronizer"
)

type AbstractPreprocessing struct {
	inputQueue               *common.PacketQueue[inner.Abstract]
	wordsExchange            middleware.Router
	words                    *common.Batcher[inner.AbstractWords]
	until2020                middleware.Router
	until2020Counts          *common.Batcher[inner.AbstractWordCount]
	from2021                 *common.PacketQueue[inner.AbstractWordCount]
	frequencyCollectorAmount int
	averageCalculatorAmount  int
	wordsSync                *synchronizer.Synchronizer
	from2021Sync             *synchronizer.Synchronizer
	until2020Sync            *synchronizer.Synchronizer

	mu       sync.Mutex
	finished map[clientid.ID]map[syncTarget]bool
}

func NewAbstractPreprocessing(cfg *config.Config) (*AbstractPreprocessing, error) {
	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}

	inputQueue, err := common.NewPacketQueue[inner.Abstract](common.QueueAbstract, connSettings, cfg.BatchSize)
	if err != nil {
		return nil, err
	}

	wordsExchange, err := middleware.CreateExchangeMiddleware(common.ExchangeAbstractWords, nil, connSettings, "")
	if err != nil {
		inputQueue.Close()
		return nil, err
	}
	if err := common.DeclarePartitionQueues(wordsExchange, common.ExchangeAbstractWords, cfg.FrequencyCollectorAmount); err != nil {
		inputQueue.Close()
		wordsExchange.Close()
		return nil, err
	}

	until2020, err := middleware.CreateExchangeMiddleware(common.ExchangeAbstractsUntil2020, nil, connSettings, "")
	if err != nil {
		inputQueue.Close()
		wordsExchange.Close()
		return nil, err
	}
	if err := common.DeclarePartitionQueues(until2020, common.ExchangeAbstractsUntil2020, cfg.AverageCalculatorAmount); err != nil {
		inputQueue.Close()
		wordsExchange.Close()
		until2020.Close()
		return nil, err
	}

	from2021, err := common.NewPacketQueue[inner.AbstractWordCount](common.QueueAbstractsFrom2021, connSettings, cfg.BatchSize)
	if err != nil {
		inputQueue.Close()
		wordsExchange.Close()
		until2020.Close()
		return nil, err
	}

	p := &AbstractPreprocessing{
		inputQueue:               inputQueue,
		wordsExchange:            wordsExchange,
		words:                    common.NewBatcher(cfg.BatchSize, common.ExchangeSender[inner.AbstractWords](wordsExchange)),
		until2020:                until2020,
		until2020Counts:          common.NewBatcher(cfg.BatchSize, common.ExchangeSender[inner.AbstractWordCount](until2020)),
		from2021:                 from2021,
		frequencyCollectorAmount: cfg.FrequencyCollectorAmount,
		averageCalculatorAmount:  cfg.AverageCalculatorAmount,
		finished:                 make(map[clientid.ID]map[syncTarget]bool),
	}

	p.wordsSync, err = p.createSynchronizer(cfg, wordsSyncExchange, cfg.WordsSyncStateDir, syncWords, connSettings)
	if err != nil {
		_ = p.Close()
		return nil, fmt.Errorf("creating words synchronizer: %w", err)
	}

	p.from2021Sync, err = p.createSynchronizer(cfg, from2021SyncExchange, cfg.From2021SyncStateDir, syncFrom2021, connSettings)
	if err != nil {
		_ = p.Close()
		return nil, fmt.Errorf("creating abstracts from 2021 synchronizer: %w", err)
	}

	p.until2020Sync, err = p.createSynchronizer(cfg, until2020SyncExchange, cfg.Until2020SyncStateDir, syncUntil2020, connSettings)
	if err != nil {
		_ = p.Close()
		return nil, fmt.Errorf("creating abstracts until 2020 synchronizer: %w", err)
	}

	return p, nil
}

func (p *AbstractPreprocessing) createSynchronizer(cfg *config.Config, exchangeName string, stateDir string, target syncTarget, connSettings middleware.ConnSettings) (*synchronizer.Synchronizer, error) {
	return synchronizer.NewSynchronizer(
		cfg.InstanceID,
		cfg.Instances,
		exchangeName,
		stateDir,
		connSettings,
		func(clientID clientid.ID) { p.onSynced(clientID, target) },
		func(clientID clientid.ID, total uint32) error { return p.onFinished(clientID, target, total) },
	)
}

func (p *AbstractPreprocessing) Run() error {
	go p.handleSignals()

	errs := make(chan error, 4)
	go func() { errs <- p.inputQueue.StartConsuming(p.handlePacket) }()
	go func() { errs <- p.wordsSync.StartConsuming() }()
	go func() { errs <- p.from2021Sync.StartConsuming() }()
	go func() { errs <- p.until2020Sync.StartConsuming() }()

	var firstErr error
	for range 4 {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
			p.Stop()
		}
	}

	return errors.Join(firstErr, p.Close())
}

func (p *AbstractPreprocessing) Stop() {
	if p.inputQueue != nil {
		_ = p.inputQueue.StopConsuming()
	}
	if p.wordsSync != nil {
		_ = p.wordsSync.StopConsuming()
	}
	if p.from2021Sync != nil {
		_ = p.from2021Sync.StopConsuming()
	}
	if p.until2020Sync != nil {
		_ = p.until2020Sync.StopConsuming()
	}
}

func (p *AbstractPreprocessing) Close() error {
	var errs []error
	if p.inputQueue != nil {
		errs = append(errs, p.inputQueue.Close())
	}
	if p.wordsExchange != nil {
		errs = append(errs, p.wordsExchange.Close())
	}
	if p.until2020 != nil {
		errs = append(errs, p.until2020.Close())
	}
	if p.from2021 != nil {
		errs = append(errs, p.from2021.Close())
	}
	if p.wordsSync != nil {
		errs = append(errs, p.wordsSync.Close())
	}
	if p.from2021Sync != nil {
		errs = append(errs, p.from2021Sync.Close())
	}
	if p.until2020Sync != nil {
		errs = append(errs, p.until2020Sync.Close())
	}
	return errors.Join(errs...)
}

func (p *AbstractPreprocessing) handleSignals() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	slog.Info("SIGTERM signal received")
	p.Stop()
}

func (p *AbstractPreprocessing) handlePacket(packet external.Packet[inner.Abstract], ack func(), nack func()) {
	if packet.IsEof {
		if err := p.handleEOF(packet); err != nil {
			slog.Error("While handling abstract EOF", "client", packet.ClientID, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	sent, err := p.handleAbstracts(packet.ClientID, packet.Items)
	if err != nil {
		slog.Error("While handling abstracts", "client", packet.ClientID, "err", err)
		nack()
		return
	}

	if err := errors.Join(
		p.words.Flush(packet.ClientID),
		p.until2020Counts.Flush(packet.ClientID),
		p.from2021.Flush(packet.ClientID),
	); err != nil {
		slog.Error("While flushing abstract outputs", "client", packet.ClientID, "err", err)
		nack()
		return
	}

	p.markSent(packet.ClientID, sent)
	if err := p.markProcessed(packet.ClientID, uint32(len(packet.Items))); err != nil {
		slog.Error("While marking abstracts as processed", "client", packet.ClientID, "err", err)
	}
	ack()
}

func (p *AbstractPreprocessing) handleAbstracts(clientID clientid.ID, batch []inner.Abstract) (sentCounts, error) {
	var total sentCounts
	for _, abstract := range batch {
		sent, err := p.handleAbstract(clientID, abstract)
		if err != nil {
			return sentCounts{}, err
		}
		total.add(sent)
	}
	return total, nil
}

func (p *AbstractPreprocessing) handleAbstract(clientID clientid.ID, abstract inner.Abstract) (sentCounts, error) {
	words := extractWords(abstract.Abstract)

	wordGroups, err := p.sendAbstractWords(clientID, abstract.InLanguage, words)
	if err != nil {
		return sentCounts{}, err
	}

	toUntil2020, toFrom2021, err := p.handleWordCount(clientID, abstract, uint32(len(words)))
	if err != nil {
		return sentCounts{}, err
	}

	sent := sentCounts{words: wordGroups}
	if toUntil2020 {
		sent.until2020 = 1
	}
	if toFrom2021 {
		sent.from2021 = 1
	}
	return sent, nil
}

func (p *AbstractPreprocessing) sendAbstractWords(clientID clientid.ID, inLanguage string, words []string) (uint32, error) {
	var groups uint32
	for partition, partitionWords := range groupWordsByPartition(clientID, words, p.frequencyCollectorAmount) {
		key := common.PartitionKey(common.ExchangeAbstractWords, partition)
		if err := p.words.Add(clientID, key, inner.AbstractWords{Words: partitionWords, InLanguage: inLanguage}); err != nil {
			return 0, fmt.Errorf("sending abstract words to %s: %w", key, err)
		}
		groups++
	}
	return groups, nil
}

func (p *AbstractPreprocessing) handleWordCount(clientID clientid.ID, abstract inner.Abstract, count uint32) (toUntil2020 bool, toFrom2021 bool, err error) {
	date, ok := parseDateModified(abstract.DateModified)
	if !ok {
		slog.Warn("Invalid date modified", "client", clientID, "date", abstract.DateModified)
		return false, false, nil
	}

	wordCount := inner.AbstractWordCount{
		Url:   abstract.Url,
		Count: count,
	}

	if date.Year() <= 2020 {
		if err := p.until2020Counts.Add(clientID, p.until2020Key(clientID), wordCount); err != nil {
			return false, false, fmt.Errorf("sending word count to abstracts until 2020: %w", err)
		}
		return true, false, nil
	}

	if err := p.from2021.SendData(clientID, wordCount); err != nil {
		return false, false, fmt.Errorf("sending word count to abstracts from 2021: %w", err)
	}
	return false, true, nil
}

func (p *AbstractPreprocessing) handleEOF(packet external.Packet[inner.Abstract]) error {
	return errors.Join(
		p.wordsSync.EndOfData(packet.ClientID, packet.Total),
		p.from2021Sync.EndOfData(packet.ClientID, packet.Total),
		p.until2020Sync.EndOfData(packet.ClientID, packet.Total),
	)
}

func (p *AbstractPreprocessing) sendUntil2020EOF(clientID clientid.ID, total uint32) error {
	data, err := external.Packet[inner.AbstractWordCount]{ClientID: clientID, IsEof: true, Total: total}.Encode()
	if err != nil {
		return err
	}
	return p.until2020.SendTo(p.until2020Key(clientID), middleware.Message{Body: string(data)})
}

func (p *AbstractPreprocessing) until2020Key(clientID clientid.ID) string {
	return common.PartitionKey(common.ExchangeAbstractsUntil2020, common.ClientPartition(clientID, p.averageCalculatorAmount))
}

func parseDateModified(value string) (time.Time, bool) {
	ms, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.UnixMilli(ms).UTC(), true
}
