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

type record struct {
	sender string
	seq    uint64
	counts counts
}

func (r record) encode() []byte {
	return fmt.Appendf(nil, "%s %d %s", r.sender, r.seq, r.counts.encode())
}

func decodeRecord(data []byte) (record, error) {
	var r record
	_, err := fmt.Sscanf(string(data), "%s %d %d %d %d", &r.sender, &r.seq, &r.counts.processed, &r.counts.results, &r.counts.images)
	return r, err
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
		for _, data := range records {
			batch, err := decodeRecord(data)
			if err != nil {
				return fmt.Errorf("WAL of client %s: %w", name, err)
			}
			total.processed += batch.counts.processed
			total.results += batch.counts.results
			total.images += batch.counts.images
			mf.markSeen(clientID, batch.sender, batch.seq)
		}

		mf.resultsSync.Restore(clientID, total.processed, total.results)
		mf.imageSync.Restore(clientID, total.processed, total.images)
		slog.Info("Client state recovered", "client", clientID, "processed", total.processed,
			"results", total.results, "images", total.images, "wal_records", len(records))
	}
	return nil
}

func (mf *MetadataFilter) seen(clientID clientid.ID, sender string, seq uint64) bool {
	mf.mu.Lock()
	defer mf.mu.Unlock()
	return seq <= mf.lastSeen[clientID][sender]
}

func (mf *MetadataFilter) markSeen(clientID clientid.ID, sender string, seq uint64) {
	mf.mu.Lock()
	defer mf.mu.Unlock()
	if mf.lastSeen[clientID] == nil {
		mf.lastSeen[clientID] = map[string]uint64{}
	}
	mf.lastSeen[clientID][sender] = max(mf.lastSeen[clientID][sender], seq)
}
