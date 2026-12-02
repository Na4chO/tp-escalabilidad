package abstractpreprocessing

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/abstract_preprocessing/config"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/persistence"
	"github.com/Na4chO/tp-escalabilidad/common/synchronizer"
)

type AbstractPreprocessing struct {
	inputQueue               *common.PacketQueue[inner.Abstract]
	wordsExchange            middleware.Router
	words                    *common.Batcher[inner.AbstractWords]
	until2020                middleware.Router
	until2020Counts          *common.Batcher[inner.AbstractWordCount]
	from2021                 middleware.Router
	from2021Counts           *common.Batcher[inner.AbstractWordCount]
	frequencyCollectorAmount int
	averageCalculatorAmount  int
	wordCounterAmount        int
	wordsSync                *synchronizer.Synchronizer
	from2021Sync             *synchronizer.Synchronizer
	until2020Sync            *synchronizer.Synchronizer
	sender                   string
	clients                  *persistence.ClientStates[counts]
}

func NewAbstractPreprocessing(cfg *config.Config) (*AbstractPreprocessing, error) {
	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}

	clients, err := persistence.NewClientStates[counts](cfg.ClientsStateDir, cfg.SnapshotInterval,
		[]string{syncWords.String(), syncFrom2021.String(), syncUntil2020.String()})
	if err != nil {
		return nil, err
	}

	inputQueue, err := common.NewPartitionConsumer[inner.Abstract](common.ExchangeAbstract, cfg.Instance, connSettings, cfg.BatchSize)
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

	from2021, err := middleware.CreateExchangeMiddleware(common.ExchangeAbstractsFrom2021, nil, connSettings, "")
	if err != nil {
		inputQueue.Close()
		wordsExchange.Close()
		until2020.Close()
		return nil, err
	}
	if err := common.DeclarePartitionQueues(from2021, common.ExchangeAbstractsFrom2021, cfg.WordCounterAmount); err != nil {
		inputQueue.Close()
		wordsExchange.Close()
		until2020.Close()
		from2021.Close()
		return nil, err
	}

	p := &AbstractPreprocessing{
		inputQueue:               inputQueue,
		wordsExchange:            wordsExchange,
		words:                    common.NewBatcher(cfg.BatchSize, common.ExchangeSender[inner.AbstractWords](wordsExchange)),
		until2020:                until2020,
		until2020Counts:          common.NewBatcher(cfg.BatchSize, common.ExchangeSender[inner.AbstractWordCount](until2020)),
		from2021:                 from2021,
		from2021Counts:           common.NewBatcher(cfg.BatchSize, common.ExchangeSender[inner.AbstractWordCount](from2021)),
		frequencyCollectorAmount: cfg.FrequencyCollectorAmount,
		averageCalculatorAmount:  cfg.AverageCalculatorAmount,
		wordCounterAmount:        cfg.WordCounterAmount,
		sender:                   "abstract_preprocessing_" + cfg.InstanceID,
		clients:                  clients,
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

	err = p.clients.Recover(func(clientID clientid.ID, total counts) {
		p.wordsSync.Restore(clientID, total.processed, total.words)
		p.until2020Sync.Restore(clientID, total.processed, total.until2020)
		p.from2021Sync.Restore(clientID, total.processed, total.from2021)
		slog.Info("Client state recovered", "client", clientID, "processed", total.processed,
			"words", total.words, "until2020", total.until2020, "from2021", total.from2021)
	})
	if err != nil {
		_ = p.Close()
		return nil, fmt.Errorf("recovering state: %w", err)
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
		p.clients.Output(target.String()),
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

func (p *AbstractPreprocessing) handlePacket(packet external.Packet[inner.Abstract], ack func(), _ func()) {
	var err error
	switch {
	case packet.IsTerminate:
		err = p.handleTerminate(packet.ClientID)
	case packet.IsEof:
		err = p.handleEOF(packet)
	default:
		err = p.handleAbstracts(packet)
	}
	if err != nil {
		// Revisar que hacer en este caso, si se puede recuperar o no. Por ahora, se detiene el proceso y se sale.
		slog.Error("While handling packet, stopping", "client", packet.ClientID, "err", err)
		os.Exit(1)
	}
	ack()
}

func (p *AbstractPreprocessing) handleAbstracts(packet external.Packet[inner.Abstract]) error {
	clientID := packet.ClientID
	if p.clients.Seen(clientID, packet.Sender, packet.Seq, packet.Index) {
		slog.Info("Discarding duplicated batch", "client", clientID, "sender", packet.Sender, "seq", packet.Seq)
		return nil
	}

	seq := p.clients.NextSeq(clientID)
	p.words.StartBatch(clientID, p.sender, seq)
	p.until2020Counts.StartBatch(clientID, p.sender, seq)
	p.from2021Counts.StartBatch(clientID, p.sender, seq)
	from2021Key := common.PartitionKey(common.ExchangeAbstractsFrom2021, int(seq%uint64(p.wordCounterAmount)))

	batch := counts{processed: uint32(len(packet.Items))}
	for _, abstract := range packet.Items {
		sent, err := p.handleAbstract(clientID, abstract, from2021Key)
		if err != nil {
			return err
		}
		batch = batch.add(sent)
	}

	if err := errors.Join(
		p.words.Flush(clientID),
		p.until2020Counts.Flush(clientID),
		p.from2021Counts.Flush(clientID),
	); err != nil {
		return err
	}
	if err := p.clients.Commit(clientID, packet.Sender, packet.Seq, packet.Index, batch.Encode()); err != nil {
		return err
	}
	p.markSent(clientID, batch)
	return p.markProcessed(clientID, batch.processed)
}

func (p *AbstractPreprocessing) handleAbstract(clientID clientid.ID, abstract inner.Abstract, from2021Key string) (counts, error) {
	words := extractWords(abstract.Abstract)

	wordGroups, err := p.sendAbstractWords(clientID, abstract.InLanguage, words)
	if err != nil {
		return counts{}, err
	}

	toUntil2020, toFrom2021, err := p.handleWordCount(clientID, abstract, uint32(len(words)), from2021Key)
	if err != nil {
		return counts{}, err
	}

	sent := counts{words: wordGroups}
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

func (p *AbstractPreprocessing) handleWordCount(clientID clientid.ID, abstract inner.Abstract, count uint32, from2021Key string) (toUntil2020 bool, toFrom2021 bool, err error) {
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

	if err := p.from2021Counts.Add(clientID, from2021Key, wordCount); err != nil {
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

func (p *AbstractPreprocessing) handleTerminate(clientID clientid.ID) error {
	if p.clients.Terminated(clientID) {
		slog.Debug("Discarding TERMINATE of a terminated client", "client", clientID)
		return nil
	}
	p.words.Discard(clientID)
	p.until2020Counts.Discard(clientID)
	p.from2021Counts.Discard(clientID)
	if err := errors.Join(
		common.BroadcastTerminate(p.wordsExchange, common.ExchangeAbstractWords, p.frequencyCollectorAmount, clientID),
		common.BroadcastTerminate(p.until2020, common.ExchangeAbstractsUntil2020, p.averageCalculatorAmount, clientID),
		common.BroadcastTerminate(p.from2021, common.ExchangeAbstractsFrom2021, p.wordCounterAmount, clientID),
	); err != nil {
		return fmt.Errorf("passing TERMINATE on: %w", err)
	}
	if err := p.clients.Terminate(clientID); err != nil {
		return err
	}
	if err := errors.Join(p.wordsSync.Drop(clientID), p.from2021Sync.Drop(clientID), p.until2020Sync.Drop(clientID)); err != nil {
		return err
	}
	slog.Info("Client terminated", "client", clientID)
	return nil
}

func (p *AbstractPreprocessing) sendUntil2020EOF(clientID clientid.ID, total uint32) error {
	data, err := external.Packet[inner.AbstractWordCount]{ClientID: clientID, IsEof: true, Total: total}.Encode()
	if err != nil {
		return err
	}
	return p.until2020.SendTo(p.until2020Key(clientID), middleware.Message{Body: string(data)})
}

func (p *AbstractPreprocessing) sendFrom2021EOF(clientID clientid.ID, total uint32) error {
	data, err := external.Packet[inner.AbstractWordCount]{ClientID: clientID, IsEof: true, Total: total}.Encode()
	if err != nil {
		return err
	}
	key := common.PartitionKey(common.ExchangeAbstractsFrom2021, common.ClientPartition(clientID, p.wordCounterAmount))
	return p.from2021.SendTo(key, middleware.Message{Body: string(data)})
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
