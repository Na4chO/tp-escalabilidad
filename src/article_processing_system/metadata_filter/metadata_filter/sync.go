package metadatafilter

import (
	"errors"
	"fmt"
	"log/slog"
	"os"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
)

const (
	resultsSyncExchange = "metadata_results_sync"
	imageSyncExchange   = "metadata_images_sync"
)

type syncTarget uint8

const (
	syncResults syncTarget = iota
	syncImages
)

func (t syncTarget) String() string {
	switch t {
	case syncImages:
		return "imageCandidates"
	case syncResults:
		return "queryResult"
	default:
		return "unknown"
	}
}

func (mf *MetadataFilter) markProcessed(clientID clientid.ID, count uint32) error {
	return errors.Join(
		mf.resultsSync.Processed(clientID, count),
		mf.imageSync.Processed(clientID, count),
	)
}

// onSynced runs before the ack of the sync message that completed the count of the client: if the node crashes in
// the middle, that message is delivered again and the closing is repeated. Finished marks the output as finished for
// the client, and the state of the client is removed once both outputs are.
func (mf *MetadataFilter) onSynced(clientID clientid.ID, target syncTarget) {
	if mf.clients.Terminated(clientID) {
		return
	}
	var err error
	switch target {
	case syncImages:
		err = errors.Join(mf.imageCandidates.Flush(clientID), mf.imageSync.Finished(clientID))
	case syncResults:
		err = errors.Join(mf.resultQueue.Flush(clientID), mf.resultsSync.Finished(clientID))
	}
	if err != nil {
		slog.Error("While finishing client output, stopping", "client", clientID, "output", target, "err", err)
		os.Exit(1)
	}
}

func (mf *MetadataFilter) onFinished(clientID clientid.ID, target syncTarget, total uint32) error {
	var err error
	switch target {
	case syncImages:
		err = mf.sendImageCandidatesEOF(clientID, total)
	case syncResults:
		err = mf.resultQueue.Send(external.Packet[inner.QueryResult]{
			ClientID: clientID,
			IsEof:    true,
			Total:    total,
			Payload:  inner.QueryResult{QueryType: inner.QueryMetadata},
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
