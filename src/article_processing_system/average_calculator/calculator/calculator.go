package calculator

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/average_calculator/config"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/persistence"
)

const averageOutput = "average"

type Calculator struct {
	input    middleware.Router
	averages middleware.Router
	sender   string
	clients  *persistence.ClientStates[stats]
}

func NewCalculator(cfg *config.Config) (*Calculator, error) {
	clients, err := persistence.NewClientStates[stats](cfg.ClientsStateDir, cfg.SnapshotInterval, []string{averageOutput})
	if err != nil {
		return nil, err
	}
	err = clients.Recover(func(clientID clientid.ID, total stats) {
		slog.Info("Client state recovered", "client", clientID, "words", total.words, "abstracts", total.abstracts)
	})
	if err != nil {
		return nil, fmt.Errorf("recovering state: %w", err)
	}

	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}
	inputKey := common.PartitionKey(common.ExchangeAbstractsUntil2020, cfg.ID)
	input, err := middleware.CreateExchangeMiddleware(common.ExchangeAbstractsUntil2020, []string{inputKey}, connSettings, inputKey)
	if err != nil {
		return nil, fmt.Errorf("creating input exchange: %w", err)
	}

	averages, err := middleware.CreateExchangeMiddleware(common.ExchangeAverages, nil, connSettings, "")
	if err != nil {
		input.Close()
		return nil, fmt.Errorf("creating averages exchange: %w", err)
	}

	return &Calculator{
		input:    input,
		averages: averages,
		sender:   "average_calculator_" + strconv.Itoa(cfg.ID),
		clients:  clients,
	}, nil
}

func (c *Calculator) Run() error {
	return common.ConsumePackets(c.input, c.handlePacket)
}

func (c *Calculator) Stop() error {
	return c.input.StopConsuming()
}

func (c *Calculator) Close() {
	c.input.Close()
	c.averages.Close()
}

func (c *Calculator) handlePacket(packet external.Packet[inner.AbstractWordCount], ack func(), _ func()) {
	var err error
	switch {
	case packet.IsTerminate:
		err = c.handleTerminate(packet.ClientID)
	case packet.IsEof:
		err = c.handleEof(packet.ClientID, packet.Total)
	default:
		err = c.handleWordCounts(packet)
	}
	if err != nil {
		slog.Error("While handling packet, stopping", "client", packet.ClientID, "err", err)
		os.Exit(1)
	}
	ack()
}

func (c *Calculator) handleTerminate(clientID clientid.ID) error {
	if c.clients.Terminated(clientID) {
		slog.Debug("Discarding TERMINATE of a terminated client", "client", clientID)
		return nil
	}
	if err := c.clients.Terminate(clientID); err != nil {
		return err
	}
	slog.Info("Client terminated", "client", clientID)
	return nil
}

func (c *Calculator) handleWordCounts(packet external.Packet[inner.AbstractWordCount]) error {
	clientID := packet.ClientID
	if c.clients.Seen(clientID, packet.Sender, packet.Seq, packet.Index) {
		slog.Info("Discarding duplicated batch", "client", clientID, "sender", packet.Sender, "seq", packet.Seq)
		return nil
	}

	batch := stats{abstracts: uint64(len(packet.Items))}
	for _, wordCount := range packet.Items {
		batch.words += uint64(wordCount.Count)
	}
	return c.clients.Commit(clientID, packet.Sender, packet.Seq, packet.Index, batch.Encode())
}

// handleEof sends the average and marks the client as finished before the ack of the EOF: if the node crashes in
// between, the EOF is delivered again and the average is sent with the same number, so the counters discard it
func (c *Calculator) handleEof(clientID clientid.ID, expected uint32) error {
	if c.clients.Finished(clientID) {
		slog.Info("Discarding EOF of a finished client", "client", clientID)
		return nil
	}
	total := c.clients.State(clientID)
	if total.abstracts != uint64(expected) {
		slog.Warn("EOF with a different amount of abstracts", "client", clientID, "abstracts", total.abstracts, "expected", expected)
	}

	var average float64
	if total.abstracts > 0 {
		average = float64(total.words) / float64(total.abstracts)
	}

	data, err := external.Packet[inner.Average]{
		ClientID: clientID,
		Sender:   c.sender,
		Seq:      c.clients.NextSeq(clientID),
		Payload:  inner.Average{Average: average},
	}.Encode()
	if err != nil {
		return err
	}
	if err := c.averages.SendTo(common.KeyAverage, middleware.Message{Body: string(data)}); err != nil {
		return err
	}
	slog.Info("Average calculated", "client", clientID, "average", average)
	return c.clients.MarkDone(clientID, averageOutput)
}
