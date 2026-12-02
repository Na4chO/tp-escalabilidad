package frequencycollector

import (
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
)

const (
	partialTopsSyncExchange = "frequency_collector_partial_tops_sync"
	resultsSyncExchange     = "frequency_collector_results_sync"
)

type syncTarget uint8

const (
	syncPartialTops syncTarget = iota
	syncResults
)

func (t syncTarget) String() string {
	switch t {
	case syncPartialTops:
		return "partialTops"
	case syncResults:
		return "queryResult"
	default:
		return "unknown"
	}
}

func (fc *FrequencyCollector) markProcessed(clientID clientid.ID, count uint32) error {
	return errors.Join(
		fc.partialTopSync.Processed(clientID, count),
		fc.resultsSync.Processed(clientID, count),
	)
}

// onSynced runs before the ack of the sync message that completed the count of the client: if the node crashes in
// the middle, that message is delivered again and the closing is repeated. Finished marks the output as finished for
// the client, and the state of the client is removed once both outputs are: the partial top is computed from it.
func (fc *FrequencyCollector) onSynced(clientID clientid.ID, target syncTarget) {
	if fc.clients.Terminated(clientID) {
		return
	}
	var err error
	switch target {
	case syncPartialTops:
		err = fc.flushPartialTop(clientID)
	case syncResults:
		err = errors.Join(fc.resultQueue.Flush(clientID), fc.resultsSync.Finished(clientID))
	}
	if err != nil {
		slog.Error("While finishing client output, stopping", "client", clientID, "output", target, "err", err)
		os.Exit(1)
	}
}

// flushPartialTop numbers the top by the batches of the client, so if it is sent again after a crash it comes out
// with the same number and the top aggregator discards it
func (fc *FrequencyCollector) flushPartialTop(clientID clientid.ID) error {
	var top []inner.WordCount
	fc.clients.View(clientID, func(state freqState) { top = fc.topWords(state) })

	if len(top) > 0 {
		err := fc.sendPartialTop(clientID, external.Packet[inner.PartialTop]{
			ClientID: clientID,
			Sender:   fc.sender,
			Seq:      fc.clients.NextSeq(clientID),
			Count:    1,
			Items:    []inner.PartialTop{{Top: top}},
		})
		if err != nil {
			return fmt.Errorf("sending partial top: %w", err)
		}
		fc.partialTopSync.Sent(clientID, 1)
	}

	return fc.partialTopSync.Finished(clientID)
}

func (fc *FrequencyCollector) onFinished(clientID clientid.ID, target syncTarget, total uint32) error {
	var err error
	switch target {
	case syncPartialTops:
		err = fc.sendPartialTop(clientID, external.Packet[inner.PartialTop]{
			ClientID: clientID,
			IsEof:    true,
			Total:    total,
		})
	case syncResults:
		err = fc.resultQueue.Send(external.Packet[inner.QueryResult]{
			ClientID: clientID,
			IsEof:    true,
			Total:    total,
			Payload:  inner.QueryResult{QueryType: inner.QueryIntersections},
		})
	default:
		err = fmt.Errorf("unknown sync target: %s", target)
	}

	if err != nil {
		return fmt.Errorf("sending %s EOF: %w", target, err)
	}

	slog.Info("Client output finished", "client", clientID, "output", target, "total", total)
	return nil
}

func (fc *FrequencyCollector) sendPartialTop(clientID clientid.ID, packet external.Packet[inner.PartialTop]) error {
	data, err := packet.Encode()
	if err != nil {
		return err
	}

	partition := common.ClientPartition(clientID, fc.topAggregatorAmount)
	key := common.PartitionKey(common.ExchangePartialTops, partition)
	return fc.partialTopsExchange.SendTo(key, middleware.Message{Body: string(data)})
}
