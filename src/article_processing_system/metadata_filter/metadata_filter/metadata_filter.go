package metadatafilter

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/metadata_filter/config"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/persistence"
	"github.com/Na4chO/tp-escalabilidad/common/synchronizer"
)

type sectionInfo struct {
	Name string `json:"name"`
}

type MetadataFilter struct {
	metadataQueue     *common.PacketQueue[inner.Metadata]
	imageCandidatesEx middleware.Router
	imageCandidates   *common.Batcher[inner.ImageCandidateMetadata]
	resultQueue       *common.PacketQueue[inner.QueryResult]
	running           atomic.Bool
	resultsSync       *synchronizer.Synchronizer
	imageSync         *synchronizer.Synchronizer
	imgFetcherCount   int
	sender            string
	clients           *persistence.ClientStates[counts]
}

func NewMetadataFilter(cfg *config.Config) (*MetadataFilter, error) {
	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}

	clients, err := persistence.NewClientStates[counts](cfg.ClientsStateDir, cfg.SnapshotInterval, []string{syncResults.String(), syncImages.String()})
	if err != nil {
		return nil, err
	}

	metadataQueue, err := common.NewPartitionConsumer[inner.Metadata](common.ExchangeMetadata, cfg.Instance, connSettings, cfg.BatchSize)
	if err != nil {
		return nil, err
	}

	resultQueue, err := common.NewPacketQueue[inner.QueryResult]("queryResult", connSettings, common.ResultsBatchSize)
	if err != nil {
		metadataQueue.Close()
		return nil, err
	}

	imageCandidatesEx, err := middleware.CreateExchangeMiddleware(common.ExchangeImageCandidates, nil, connSettings, "")
	if err != nil {
		metadataQueue.Close()
		resultQueue.Close()
		return nil, err
	}
	if err := common.DeclarePartitionQueues(imageCandidatesEx, common.ExchangeImageCandidates, cfg.ImageFetcherCount); err != nil {
		metadataQueue.Close()
		resultQueue.Close()
		imageCandidatesEx.Close()
		return nil, err
	}

	mf := &MetadataFilter{
		metadataQueue:     metadataQueue,
		imageCandidatesEx: imageCandidatesEx,
		imageCandidates:   common.NewBatcher(cfg.BatchSize, common.ExchangeSender[inner.ImageCandidateMetadata](imageCandidatesEx)),
		resultQueue:       resultQueue,
		sender:            "metadata_filter_" + cfg.InstanceID,
		imgFetcherCount:   cfg.ImageFetcherCount,
		clients:           clients,
	}
	mf.running.Store(true)

	mf.resultsSync, err = mf.createSynchronizer(cfg, resultsSyncExchange, cfg.ResultsSyncStateDir, syncResults, connSettings)
	if err != nil {
		mf.closeMiddlewares()
		return nil, err
	}
	mf.imageSync, err = mf.createSynchronizer(cfg, imageSyncExchange, cfg.ImagesSyncStateDir, syncImages, connSettings)
	if err != nil {
		mf.closeMiddlewares()
		mf.resultsSync.Close()
		return nil, err
	}

	err = mf.clients.Recover(func(clientID clientid.ID, total counts) {
		mf.resultsSync.Restore(clientID, total.processed, total.results)
		mf.imageSync.Restore(clientID, total.processed, total.images)
		slog.Info("Client state recovered", "client", clientID, "processed", total.processed, "results", total.results, "images", total.images)
	})
	if err != nil {
		mf.closeMiddlewares()
		return nil, fmt.Errorf("recovering state: %w", err)
	}
	return mf, nil
}

func (mf *MetadataFilter) createSynchronizer(cfg *config.Config, exchangeName string, stateDir string, target syncTarget, connSettings middleware.ConnSettings) (*synchronizer.Synchronizer, error) {
	return synchronizer.NewSynchronizer(
		cfg.InstanceID,
		cfg.Instances,
		exchangeName,
		stateDir,
		connSettings,
		mf.clients.Output(target.String()),
		func(clientID clientid.ID) { mf.onSynced(clientID, target) },
		func(clientID clientid.ID, total uint32) error { return mf.onFinished(clientID, target, total) },
	)
}

func (mf *MetadataFilter) Run() error {
	go mf.handleSignals()

	errs := make(chan error, 3)
	go func() {
		errs <- mf.metadataQueue.StartConsuming(func(packet external.Packet[inner.Metadata], ack, nack func()) {
			mf.handleMetadataPacket(packet, ack, nack)
		})
	}()
	go func() { errs <- mf.imageSync.StartConsuming() }()
	go func() { errs <- mf.resultsSync.StartConsuming() }()

	var firstErr error
	for range 3 {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
		}
		mf.stop()
	}
	err := errors.Join(firstErr, mf.closeMiddlewares())

	if mf.running.Load() {
		return err
	}

	return nil
}

func (mf *MetadataFilter) stop() {
	mf.metadataQueue.StopConsuming()
	mf.imageSync.StopConsuming()
	mf.resultsSync.StopConsuming()
}

func (mf *MetadataFilter) handleSignals() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	slog.Info("SIGTERM signal received")
	mf.running.Store(false)
	mf.stop()
}

func (mf *MetadataFilter) closeMiddlewares() error {
	return errors.Join(
		mf.metadataQueue.StopConsuming(),
		mf.metadataQueue.Close(),
		mf.imageCandidatesEx.Close(),
		mf.resultQueue.Close(),
		mf.resultsSync.Close(),
		mf.imageSync.Close(),
	)
}

func (mf *MetadataFilter) handleMetadataPacket(packet external.Packet[inner.Metadata], ack func(), _ func()) {
	var err error
	switch {
	case packet.IsTerminate:
		err = mf.handleTerminate(packet.ClientID)
	case packet.IsEof:
		err = mf.handleEOFPacket(packet)
	default:
		err = mf.handleMetadata(packet)
	}
	if err != nil {
		// Ante cualquier error en el manejo en un paquete, se detiene el proceso y se espera a ser reanimado por el Watchdog. Revisar como solucionar esto con NACK
		slog.Error("While handling packet, stopping", "client", packet.ClientID, "err", err)
		os.Exit(1)
	}
	ack()
}

func (mf *MetadataFilter) handleMetadata(packet external.Packet[inner.Metadata]) error {
	clientID := packet.ClientID
	if mf.clients.Seen(clientID, packet.Sender, packet.Seq, packet.Index) {
		slog.Info("Discarding duplicated batch", "client", clientID, "sender", packet.Sender, "seq", packet.Seq)
		return nil
	}

	// The outputs are numbered by the batches of the client processed so far, so they come out the same if the batch
	// is processed again after a crash
	seq := mf.clients.NextSeq(clientID)
	mf.resultQueue.StartBatch(clientID, mf.sender, seq)
	mf.imageCandidates.StartBatch(clientID, mf.sender, seq)

	batchCounts := counts{processed: uint32(len(packet.Items))}
	for _, metadata := range packet.Items {
		result, image, err := mf.filterMetadata(clientID, metadata)
		if err != nil {
			return err
		}
		if result {
			batchCounts.results++
		}
		if image {
			batchCounts.images++
		}
	}

	if err := errors.Join(mf.resultQueue.Flush(clientID), mf.imageCandidates.Flush(clientID)); err != nil {
		return err
	}
	if err := mf.clients.Commit(clientID, packet.Sender, packet.Seq, packet.Index, batchCounts.Encode()); err != nil {
		return err
	}
	mf.resultsSync.Sent(clientID, batchCounts.results)
	mf.imageSync.Sent(clientID, batchCounts.images)
	return mf.markProcessed(clientID, batchCounts.processed)
}

func (mf *MetadataFilter) filterMetadata(clientID clientid.ID, metadata inner.Metadata) (bool, bool, error) {
	date, ok := parseDateModified(metadata.DateModified)
	if !ok {
		slog.Warn("Invalid date modified", "date", metadata.DateModified)
		return false, false, nil
	}
	if isAfter2020(date) {
		return false, false, nil
	}
	result := metadata.InLanguage == "en"
	if result {
		queryResult := inner.QueryResult{
			QueryType:    inner.QueryMetadata,
			Url:          metadata.Url,
			DateModified: date.Format(time.RFC3339),
		}
		if err := mf.resultQueue.SendData(clientID, queryResult); err != nil {
			return false, false, err
		}
	}
	image := hasBiographySection(metadata.Sections)
	if image {
		candidate := inner.ImageCandidateMetadata{
			Url:      metadata.Url,
			Name:     metadata.Name,
			ImageUrl: metadata.ImageUrl,
		}
		if err := mf.imageCandidates.Add(clientID, imageKey(mf.imagePartition(metadata.ImageUrl)), candidate); err != nil {
			return false, false, err
		}
	}
	return result, image, nil
}

func (mf *MetadataFilter) handleEOFPacket(packet external.Packet[inner.Metadata]) error {
	return errors.Join(
		mf.resultsSync.EndOfData(packet.ClientID, packet.Total),
		mf.imageSync.EndOfData(packet.ClientID, packet.Total),
	)
}

func (mf *MetadataFilter) handleTerminate(clientID clientid.ID) error {
	if mf.clients.Terminated(clientID) {
		slog.Debug("Discarding TERMINATE of a terminated client", "client", clientID)
		return nil
	}
	mf.resultQueue.Discard(clientID)
	mf.imageCandidates.Discard(clientID)
	if err := common.BroadcastTerminate(mf.imageCandidatesEx, common.ExchangeImageCandidates, mf.imgFetcherCount, clientID); err != nil {
		return fmt.Errorf("passing TERMINATE on to image candidates: %w", err)
	}
	if err := mf.clients.Terminate(clientID); err != nil {
		return err
	}
	if err := errors.Join(mf.resultsSync.Drop(clientID), mf.imageSync.Drop(clientID)); err != nil {
		return err
	}
	slog.Info("Client terminated", "client", clientID)
	return nil
}

func (mf *MetadataFilter) imagePartition(url string) int {
	if mf.imgFetcherCount <= 0 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(url))
	return int(h.Sum32()) % mf.imgFetcherCount
}

func (mf *MetadataFilter) sendImageCandidatesEOF(clientID clientid.ID, total uint32) error {
	data, err := external.Packet[inner.ImageCandidateMetadata]{ClientID: clientID, IsEof: true, Total: total}.Encode()
	if err != nil {
		return err
	}
	key := imageKey(common.ClientPartition(clientID, mf.imgFetcherCount))
	return mf.imageCandidatesEx.SendTo(key, middleware.Message{Body: string(data)})
}

func imageKey(partition int) string {
	return common.PartitionKey(common.ExchangeImageCandidates, partition)
}

func parseDateModified(value string) (time.Time, bool) {
	ms, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.UnixMilli(ms).UTC(), true
}

func isAfter2020(date time.Time) bool {
	return date.Year() > 2020
}

func hasBiographySection(rawSections string) bool {
	if rawSections == "" {
		return false
	}
	var sections []sectionInfo
	if err := json.Unmarshal([]byte(rawSections), &sections); err != nil {
		return false
	}
	for _, section := range sections {
		name := strings.ToLower(strings.TrimSpace(section.Name))
		if name == "biography" || name == "biographie" {
			return true
		}
	}
	return false
}
