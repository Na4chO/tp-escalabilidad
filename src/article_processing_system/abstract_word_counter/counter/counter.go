package counter

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"sync"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/abstract_word_counter/config"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/persistence"
	"github.com/Na4chO/tp-escalabilidad/common/synchronizer"
)

const resultsOutput = "queryResult"

type Counter struct {
	input        *common.PacketQueue[inner.AbstractWordCount]
	synchronizer *synchronizer.Synchronizer
	averages     middleware.Router
	results      *common.PacketQueue[inner.QueryResult]
	sender       string
	clients      *persistence.ClientStates[state]
	closing      sync.Mutex // the closing can be triggered by the synchronizer and by the average at the same time
}

func NewCounter(cfg *config.Config) (*Counter, error) {
	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}
	// Without snapshots: the closing goes through every word count of the client in the WAL
	clients, err := persistence.NewClientStates[state](cfg.ClientsStateDir, 0, []string{resultsOutput})
	if err != nil {
		return nil, err
	}

	c := &Counter{
		sender:  "abstract_word_counter_" + cfg.InstanceID,
		clients: clients,
	}

	input, err := common.NewPartitionConsumer[inner.AbstractWordCount](common.ExchangeAbstractsFrom2021, cfg.Instance, connSettings, cfg.BatchSize)
	if err != nil {
		return nil, fmt.Errorf("creating input queue: %w", err)
	}

	syncer, err := synchronizer.NewSynchronizer(cfg.InstanceID, cfg.Instances, "abstract_word_counter_sync", cfg.SyncStateDir, connSettings,
		clients.Output(resultsOutput), c.onSynced, c.onFinished)
	if err != nil {
		input.Close()
		return nil, fmt.Errorf("creating synchronizer: %w", err)
	}

	averages, err := middleware.CreateExchangeMiddleware(common.ExchangeAverages, []string{common.KeyAverage}, connSettings, common.InstanceQueue(common.ExchangeAverages, cfg.InstanceID))
	if err != nil {
		input.Close()
		syncer.Close()
		return nil, fmt.Errorf("creating averages exchange: %w", err)
	}

	results, err := common.NewPacketQueue[inner.QueryResult](common.QueueQueryResult, connSettings, cfg.BatchSize)
	if err != nil {
		input.Close()
		syncer.Close()
		averages.Close()
		return nil, fmt.Errorf("creating results queue: %w", err)
	}

	c.input = input
	c.synchronizer = syncer
	c.averages = averages
	c.results = results

	err = clients.Recover(func(clientID clientid.ID, total state) {
		syncer.Restore(clientID, total.processed, 0)
		slog.Info("Client state recovered", "client", clientID, "processed", total.processed,
			"has_average", total.hasAverage, "average", total.average)
	})
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("recovering state: %w", err)
	}
	return c, nil
}

func (c *Counter) Run() error {
	errs := make(chan error, 3)
	go func() { errs <- c.synchronizer.StartConsuming() }()
	go func() { errs <- common.ConsumePackets(c.averages, c.handleAverage) }()
	go func() { errs <- c.input.StartConsuming(c.handleInput) }()

	var firstErr error
	for range 3 {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
			c.Stop()
		}
	}
	return firstErr
}

func (c *Counter) Stop() {
	c.input.StopConsuming()
	c.synchronizer.StopConsuming()
	c.averages.StopConsuming()
}

func (c *Counter) Close() {
	c.input.Close()
	c.synchronizer.Close()
	c.averages.Close()
	c.results.Close()
}

func (c *Counter) handleInput(packet external.Packet[inner.AbstractWordCount], ack func(), _ func()) {
	var err error
	switch {
	case packet.IsTerminate:
		err = c.handleTerminate(packet.ClientID)
	case packet.IsEof:
		err = c.synchronizer.EndOfData(packet.ClientID, packet.Total)
	default:
		err = c.handleWordCounts(packet)
	}
	if err != nil {
		slog.Error("While handling word counts, stopping", "client", packet.ClientID, "err", err)
		os.Exit(1)
	}
	ack()
}

func (c *Counter) handleTerminate(clientID clientid.ID) error {
	if c.clients.Terminated(clientID) {
		slog.Debug("Discarding TERMINATE of a terminated client", "client", clientID)
		return nil
	}
	c.results.Discard(clientID)
	if err := c.clients.Terminate(clientID); err != nil {
		return err
	}
	if err := c.synchronizer.Drop(clientID); err != nil {
		return err
	}
	slog.Info("Client terminated", "client", clientID)
	return nil
}

func (c *Counter) handleWordCounts(packet external.Packet[inner.AbstractWordCount]) error {
	clientID := packet.ClientID
	if c.clients.Seen(clientID, packet.Sender, packet.Seq, packet.Index) {
		slog.Info("Discarding duplicated batch", "client", clientID, "sender", packet.Sender, "seq", packet.Seq)
		return nil
	}
	if err := c.clients.Commit(clientID, packet.Sender, packet.Seq, packet.Index, encodeCounts(packet.Items)); err != nil {
		return err
	}
	return c.synchronizer.Processed(clientID, uint32(len(packet.Items)))
}

// handleAverage tries the closing even if the average is repeated: it is delivered again when the node crashed while
// closing the client after storing it
func (c *Counter) handleAverage(packet external.Packet[inner.Average], ack func(), _ func()) {
	clientID := packet.ClientID
	if c.clients.Terminated(clientID) {
		// The average calculator can send it after the TERMINATE got here
		slog.Debug("Discarding average of a terminated client", "client", clientID)
		ack()
		return
	}
	if c.clients.Seen(clientID, packet.Sender, packet.Seq, packet.Index) {
		slog.Info("Discarding duplicated average", "client", clientID, "sender", packet.Sender, "seq", packet.Seq)
	} else if err := c.clients.Commit(clientID, packet.Sender, packet.Seq, packet.Index, encodeAverage(packet.Payload.Average)); err != nil {
		slog.Error("While storing average, stopping", "client", clientID, "err", err)
		os.Exit(1)
	}
	c.closeIfReady(clientID)
	ack()
}

// onSynced runs before the ack of the sync message that completed the counts of the client
func (c *Counter) onSynced(clientID clientid.ID) {
	c.closeIfReady(clientID)
}

// closeIfReady filters the client once it has both its average and all its word counts among the peers. It is called
// before the ack of whichever of the two arrives last, so a crash while closing delivers that message again and the
// closing is repeated. Both conditions come from disk (the average from the WAL of the client, the counts from the
// WAL of the synchronizer), so they are still known after a crash.
func (c *Counter) closeIfReady(clientID clientid.ID) {
	c.closing.Lock()
	defer c.closing.Unlock()

	if c.clients.Terminated(clientID) {
		return
	}
	if !c.clients.State(clientID).hasAverage || !c.synchronizer.Consumed(clientID) {
		return
	}
	if err := c.filter(clientID); err != nil {
		slog.Error("While filtering client, stopping", "client", clientID, "err", err)
		os.Exit(1)
	}
}

// filter can run more than once for a client after a crash: the results come out with the same numbers, so the
// server discards them, and the sent count is set instead of added. Finished marks the output as finished, which
// removes the state of the client.
func (c *Counter) filter(clientID clientid.ID) error {
	total := c.clients.State(clientID)
	c.results.StartBatch(clientID, c.sender, c.clients.NextSeq(clientID))

	var passed uint32
	err := c.clients.Records(clientID, func(batch []byte) error {
		if bytes.HasPrefix(batch, []byte(averagePrefix)) {
			return nil
		}
		return scanCounts(batch, func(url string, count uint32) error {
			if float64(count) <= total.average {
				return nil
			}
			passed++
			return c.results.SendData(clientID, inner.QueryResult{
				QueryType: inner.QueryAbstractAboveAverage,
				Url:       url,
				WordCount: count,
			})
		})
	})
	if err != nil {
		return err
	}
	if err := c.results.Flush(clientID); err != nil {
		return err
	}
	slog.Info("Client filtered", "client", clientID, "average", total.average, "articles", total.processed, "passed", passed)

	c.synchronizer.SetSent(clientID, passed)
	return c.synchronizer.Finished(clientID)
}

func (c *Counter) onFinished(clientID clientid.ID, total uint32) error {
	err := c.results.Send(external.Packet[inner.QueryResult]{
		ClientID: clientID,
		IsEof:    true,
		Total:    total,
		Payload:  inner.QueryResult{QueryType: inner.QueryAbstractAboveAverage},
	})
	if err != nil {
		return fmt.Errorf("sending results EOF: %w", err)
	}
	slog.Info("Client finished", "client", clientID, "total", total)
	return nil
}
