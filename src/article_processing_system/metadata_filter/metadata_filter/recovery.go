package metadatafilter

import (
	"fmt"
	"log/slog"
	"strconv"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
)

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

		processed, err := parseCount(snapshot)
		if err != nil {
			return fmt.Errorf("snapshot of client %s: %w", name, err)
		}
		for _, record := range records {
			count, err := parseCount(record)
			if err != nil {
				return fmt.Errorf("WAL of client %s: %w", name, err)
			}
			processed += count
		}

		mf.resultsSync.Restore(clientID, processed)
		mf.imageSync.Restore(clientID, processed)
		slog.Info("Client state recovered", "client", clientID, "processed", processed, "wal_records", len(records))
	}
	return nil
}

func parseCount(data []byte) (uint32, error) {
	if len(data) == 0 {
		return 0, nil
	}
	count, err := strconv.ParseUint(string(data), 10, 32)
	return uint32(count), err
}
