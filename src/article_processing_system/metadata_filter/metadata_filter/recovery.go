package metadatafilter

import (
	"fmt"
	"log/slog"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
)

type counts struct {
	processed uint32
	results   uint32
	images    uint32
}

func (c counts) encode() []byte {
	return fmt.Appendf(nil, "%d %d %d", c.processed, c.results, c.images)
}

func decodeCounts(data []byte) (counts, error) {
	var c counts
	if len(data) == 0 {
		return c, nil
	}
	_, err := fmt.Sscanf(string(data), "%d %d %d", &c.processed, &c.results, &c.images)
	return c, err
}

func (mf *MetadataFilter) recover() error {
	clients, err := mf.store.Clients()
	if err != nil {
		return fmt.Errorf("listing clients: %w", err)
	}
	for _, name := range clients {
		clientID, err := clientid.Parse(name)
		if err != nil {
			return err
		}
		snapshot, records, err := mf.store.Load(name)
		if err != nil {
			return fmt.Errorf("loading client %s: %w", name, err)
		}

		total, err := decodeCounts(snapshot)
		if err != nil {
			return fmt.Errorf("snapshot of client %s: %w", name, err)
		}
		for _, record := range records {
			batch, err := decodeCounts(record)
			if err != nil {
				return fmt.Errorf("WAL of client %s: %w", name, err)
			}
			total.processed += batch.processed
			total.results += batch.results
			total.images += batch.images
		}

		mf.resultsSync.Restore(clientID, total.processed, total.results)
		mf.imageSync.Restore(clientID, total.processed, total.images)
		slog.Info("Client state recovered", "client", clientID, "processed", total.processed,
			"results", total.results, "images", total.images, "wal_records", len(records))
	}
	return nil
}
