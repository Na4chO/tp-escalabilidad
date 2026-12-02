package imagefetcher

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/image_fetcher/config"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
	"github.com/Na4chO/tp-escalabilidad/common/persistence"
	"github.com/Na4chO/tp-escalabilidad/common/synchronizer"
)

const (
	syncExchange      = "image_fetcher_sync"
	resultsOutput     = "queryResult"
	fetchAttempts     = 5
	fetchRetryBackoff = time.Second
	maxRetryWait      = time.Minute
)

type ImageFetcher struct {
	resultQueue      *common.PacketQueue[inner.QueryResult]
	candidates       *common.PacketQueue[inner.ImageCandidateMetadata]
	synchronizer     *synchronizer.Synchronizer
	imageCache       *ImageCache
	running          atomic.Bool
	userAgent        string
	httpClient       *http.Client
	downloadRateMbps float64
	sender           string
	clients          *persistence.ClientStates[counts]
}

func NewImageFetcher(cfg *config.Config) (*ImageFetcher, error) {
	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}

	clients, err := persistence.NewClientStates[counts](cfg.ClientsStateDir, cfg.SnapshotInterval, []string{resultsOutput})
	if err != nil {
		return nil, err
	}

	candidates, err := common.NewPartitionConsumer[inner.ImageCandidateMetadata](common.ExchangeImageCandidates, cfg.Partition, connSettings, 1)
	if err != nil {
		return nil, err
	}

	resultQueue, err := common.NewPacketQueue[inner.QueryResult](common.QueueQueryResult, connSettings, common.ResultsBatchSize)
	if err != nil {
		candidates.Close()
		return nil, err
	}

	f := &ImageFetcher{
		resultQueue:      resultQueue,
		candidates:       candidates,
		imageCache:       NewImageCache(cfg.ImageCacheSize),
		userAgent:        cfg.UserAgent,
		downloadRateMbps: cfg.DownloadRateMbps,
		httpClient:       &http.Client{Timeout: 30 * time.Second},
		sender:           "image_fetcher_" + strconv.Itoa(cfg.Partition),
		clients:          clients,
	}

	f.synchronizer, err = synchronizer.NewSynchronizer(strconv.Itoa(cfg.Partition), cfg.Instances, syncExchange, cfg.SyncStateDir, connSettings,
		clients.Output(resultsOutput), f.onSynced, f.onFinished)
	if err != nil {
		candidates.Close()
		resultQueue.Close()
		return nil, err
	}

	err = f.clients.Recover(func(clientID clientid.ID, total counts) {
		f.synchronizer.Restore(clientID, total.processed, total.sent)
		slog.Info("Client state recovered", "client", clientID, "processed", total.processed, "sent", total.sent)
	})
	if err != nil {
		f.closeMiddlewares()
		return nil, fmt.Errorf("recovering state: %w", err)
	}

	f.running.Store(true)
	return f, nil
}

func (f *ImageFetcher) Run() error {
	go f.handleSignals()

	errs := make(chan error, 2)
	go func() { errs <- f.candidates.StartConsuming(f.handleCandidatesPacket) }()
	go func() { errs <- f.synchronizer.StartConsuming() }()

	var firstErr error
	for range 2 {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
		}
		f.stop()
	}
	err := errors.Join(firstErr, f.closeMiddlewares())

	if f.running.Load() {
		return err
	}
	return nil
}

func (f *ImageFetcher) stop() {
	f.candidates.StopConsuming()
	f.synchronizer.StopConsuming()
}

func (f *ImageFetcher) handleSignals() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	slog.Info("SIGTERM signal received")
	f.running.Store(false)
	f.stop()
}

func (f *ImageFetcher) closeMiddlewares() error {
	return errors.Join(
		f.candidates.Close(),
		f.synchronizer.Close(),
		f.resultQueue.Close(),
	)
}

func (f *ImageFetcher) handleCandidatesPacket(packet external.Packet[inner.ImageCandidateMetadata], ack func(), _ func()) {
	var err error
	switch {
	case packet.IsTerminate:
		err = f.handleTerminate(packet.ClientID)
	case packet.IsEof:
		err = f.synchronizer.EndOfData(packet.ClientID, packet.Total)
	default:
		err = f.handleCandidates(packet)
	}
	if err != nil {
		// Without the ack rabbit delivers the packet again once the watchdog revives the node
		slog.Error("While handling packet, stopping", "client", packet.ClientID, "err", err)
		os.Exit(1)
	}
	ack()
}

func (f *ImageFetcher) handleTerminate(clientID clientid.ID) error {
	if f.clients.Terminated(clientID) {
		slog.Debug("Discarding TERMINATE of a terminated client", "client", clientID)
		return nil
	}
	f.resultQueue.Discard(clientID)
	if err := f.clients.Terminate(clientID); err != nil {
		return err
	}
	if err := f.synchronizer.Drop(clientID); err != nil {
		return err
	}
	slog.Info("Client terminated", "client", clientID)
	return nil
}

// handleCandidates publishes the results of the batch and persists its counts before it is acked
func (f *ImageFetcher) handleCandidates(packet external.Packet[inner.ImageCandidateMetadata]) error {
	clientID := packet.ClientID
	if f.clients.Seen(clientID, packet.Sender, packet.Seq, packet.Index) {
		slog.Info("Discarding duplicated batch", "client", clientID, "sender", packet.Sender, "seq", packet.Seq)
		return nil
	}

	// The results are numbered by the batches of the client processed so far, so they come out the same if the batch
	// is processed again after a crash
	f.resultQueue.StartBatch(clientID, f.sender, f.clients.NextSeq(clientID))

	batchCounts := counts{processed: uint32(len(packet.Items))}
	for i, candidate := range packet.Items {
		sent, err := f.handleCandidate(clientID, uint32(i), candidate)
		if err != nil {
			return err
		}
		if sent {
			batchCounts.sent++
		}
	}

	if err := f.resultQueue.Flush(clientID); err != nil {
		return err
	}
	if err := f.clients.Commit(clientID, packet.Sender, packet.Seq, packet.Index, batchCounts.Encode()); err != nil {
		return err
	}
	f.synchronizer.Sent(clientID, batchCounts.sent)
	return f.synchronizer.Processed(clientID, batchCounts.processed)
}

func (f *ImageFetcher) handleCandidate(clientID clientid.ID, position uint32, metadata inner.ImageCandidateMetadata) (bool, error) {
	if metadata.ImageUrl == "" {
		return false, nil
	}

	image, ok := f.imageCache.Get(metadata.ImageUrl)
	if !ok {
		var err error
		if image, err = f.fetchImage(metadata.ImageUrl); err != nil {
			slog.Warn("Skipping article, could not fetch image", "url", metadata.Url, "image", metadata.ImageUrl, "err", err)
			return false, nil
		}
		f.imageCache.Put(metadata.ImageUrl, image)
	}

	return true, f.sendResult(clientID, position, metadata, image)
}

func (f *ImageFetcher) sendResult(clientID clientid.ID, position uint32, metadata inner.ImageCandidateMetadata, image []byte) error {
	if err := f.resultQueue.SendDataAt(clientID, position, inner.QueryResult{
		QueryType: inner.QueryImage,
		Name:      metadata.Name,
		Url:       metadata.Url,
		Image:     image,
	}); err != nil {
		return err
	}
	return nil
}

// onSynced runs before the ack of the sync message that completed the count of the client: if the node crashes in
// the middle, that message is delivered again and the closing is repeated. Finished marks the only output of the node
// as finished for the client, which removes its state.
func (f *ImageFetcher) onSynced(clientID clientid.ID) {
	if f.clients.Terminated(clientID) {
		return
	}
	if err := errors.Join(f.resultQueue.Flush(clientID), f.synchronizer.Finished(clientID)); err != nil {
		slog.Error("While finishing client, stopping", "client", clientID, "err", err)
		os.Exit(1)
	}
}

func (f *ImageFetcher) onFinished(clientID clientid.ID, total uint32) error {
	err := f.resultQueue.Send(external.Packet[inner.QueryResult]{
		ClientID: clientID,
		IsEof:    true,
		Total:    total,
		Payload:  inner.QueryResult{QueryType: inner.QueryImage},
	})
	if err != nil {
		return fmt.Errorf("sending results EOF: %w", err)
	}
	slog.Info("Client finished", "client", clientID, "total", total)
	return nil
}

func (f *ImageFetcher) fetchImage(url string) ([]byte, error) {
	backoff := fetchRetryBackoff
	for attempt := 1; ; attempt++ {
		image, retryAfter, err := f.requestImage(url)
		if err == nil || retryAfter < 0 || attempt == fetchAttempts {
			return image, err
		}
		if retryAfter == 0 {
			retryAfter = backoff
			backoff *= 2
		}
		if retryAfter > maxRetryWait {
			return nil, fmt.Errorf("%w, retry after %s", err, retryAfter)
		}
		time.Sleep(retryAfter)
	}
}

func (f *ImageFetcher) requestImage(url string) ([]byte, time.Duration, error) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return nil, -1, err
	}
	req.Header.Set("User-Agent", f.userAgent)
	req.Header.Set("Accept", "image/*")
	response, err := f.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusTooManyRequests {
		seconds, _ := strconv.Atoi(response.Header.Get("Retry-After"))
		return nil, time.Duration(seconds) * time.Second, fmt.Errorf("rate limited fetching image")
	}
	if response.StatusCode != http.StatusOK {
		return nil, -1, fmt.Errorf("unexpected status code from image: %d", response.StatusCode)
	}
	imgBytes, err := io.ReadAll(newRateLimitedReader(response.Body, f.downloadRateMbps))
	if err != nil {
		return nil, 0, fmt.Errorf("failed to read image body: %w", err)
	}
	return imgBytes, -1, nil
}
