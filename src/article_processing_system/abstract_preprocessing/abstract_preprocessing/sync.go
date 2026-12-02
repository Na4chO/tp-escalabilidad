package abstractpreprocessing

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
	"github.com/Na4chO/tp-escalabilidad/common/synchronizer"
)

const (
	wordsSyncExchange     = "abstract_preprocessing_words_sync"
	from2021SyncExchange  = "abstract_preprocessing_from_2021_sync"
	until2020SyncExchange = "abstract_preprocessing_until_2020_sync"
)

type syncTarget uint8

const (
	syncWords syncTarget = iota
	syncFrom2021
	syncUntil2020
)

func (t syncTarget) String() string {
	switch t {
	case syncWords:
		return "abstractWords"
	case syncFrom2021:
		return "abstracts_from_2021"
	case syncUntil2020:
		return "abstracts_until_2020"
	default:
		return "unknown"
	}
}

func (p *AbstractPreprocessing) markSent(clientID clientid.ID, sent counts) {
	p.wordsSync.Sent(clientID, sent.words)
	p.until2020Sync.Sent(clientID, sent.until2020)
	p.from2021Sync.Sent(clientID, sent.from2021)
}

func (p *AbstractPreprocessing) markProcessed(clientID clientid.ID, count uint32) error {
	return errors.Join(
		p.wordsSync.Processed(clientID, count),
		p.from2021Sync.Processed(clientID, count),
		p.until2020Sync.Processed(clientID, count),
	)
}

// onSynced runs before the ack of the sync message that completed the count of the client: if the node crashes in
// the middle, that message is delivered again and the closing is repeated. Finished marks the output as finished for
// the client, and the state of the client is removed once the three outputs are.
func (p *AbstractPreprocessing) onSynced(clientID clientid.ID, target syncTarget) {
	if p.clients.Terminated(clientID) {
		return
	}
	syncer := p.synchronizerFor(target)
	if syncer == nil {
		return
	}

	if err := errors.Join(p.flush(clientID, target), syncer.Finished(clientID)); err != nil {
		slog.Error("While finishing client output, stopping", "client", clientID, "output", target, "err", err)
		os.Exit(1)
	}
}

func (p *AbstractPreprocessing) onFinished(clientID clientid.ID, target syncTarget, total uint32) error {
	if err := p.sendEOF(clientID, target, total); err != nil {
		return fmt.Errorf("sending %s EOF: %w", target, err)
	}

	slog.Info("Client output finished", "client", clientID, "output", target, "total", total)
	return nil
}

func (p *AbstractPreprocessing) sendEOF(clientID clientid.ID, target syncTarget, total uint32) error {
	switch target {
	case syncWords:
		return p.sendAbstractWordsEOF(clientID, total)
	case syncFrom2021:
		return p.sendFrom2021EOF(clientID, total)
	case syncUntil2020:
		return p.sendUntil2020EOF(clientID, total)
	default:
		return fmt.Errorf("unknown sync target: %s", target)
	}
}

func (p *AbstractPreprocessing) flush(clientID clientid.ID, target syncTarget) error {
	switch target {
	case syncWords:
		return p.words.Flush(clientID)
	case syncFrom2021:
		return p.from2021Counts.Flush(clientID)
	case syncUntil2020:
		return p.until2020Counts.Flush(clientID)
	default:
		return fmt.Errorf("unknown sync target: %s", target)
	}
}

func (p *AbstractPreprocessing) sendAbstractWordsEOF(clientID clientid.ID, total uint32) error {
	partition := common.ClientPartition(clientID, p.frequencyCollectorAmount)
	key := common.PartitionKey(common.ExchangeAbstractWords, partition)
	data, err := external.Packet[inner.AbstractWords]{
		ClientID: clientID,
		IsEof:    true,
		Total:    total,
	}.Encode()
	if err != nil {
		return err
	}

	return p.wordsExchange.SendTo(key, middleware.Message{Body: string(data)})
}

func (p *AbstractPreprocessing) synchronizerFor(target syncTarget) *synchronizer.Synchronizer {
	switch target {
	case syncWords:
		return p.wordsSync
	case syncFrom2021:
		return p.from2021Sync
	case syncUntil2020:
		return p.until2020Sync
	default:
		return nil
	}
}
