package metadatafilter

import (
	"fmt"
	"log/slog"
	"strings"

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

func decodeCounts(data string) (counts, error) {
	var c counts
	_, err := fmt.Sscanf(data, "%d %d %d", &c.processed, &c.results, &c.images)
	return c, err
}

func (c counts) add(other counts) counts {
	return counts{processed: c.processed + other.processed, results: c.results + other.results, images: c.images + other.images}
}

func encodeSnapshot(total counts, lastSeen map[string]uint64) []byte {
	data := total.encode()
	for sender, seq := range lastSeen {
		data = fmt.Appendf(data, "\n%s %d", sender, seq)
	}
	return data
}

func decodeSnapshot(data []byte) (counts, map[string]uint64, error) {
	lastSeen := map[string]uint64{}
	if len(data) == 0 {
		return counts{}, lastSeen, nil
	}
	lines := strings.Split(string(data), "\n")
	total, err := decodeCounts(lines[0])
	if err != nil {
		return counts{}, nil, err
	}
	for _, line := range lines[1:] {
		var sender string
		var seq uint64
		if _, err := fmt.Sscanf(line, "%s %d", &sender, &seq); err != nil {
			return counts{}, nil, err
		}
		lastSeen[sender] = seq
	}
	return total, lastSeen, nil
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

		total, lastSeen, err := decodeSnapshot(snapshot)
		if err != nil {
			return fmt.Errorf("snapshot of client %s: %w", name, err)
		}
		for sender, seq := range lastSeen {
			mf.markSeen(clientID, sender, seq)
		}
		for _, data := range records {
			batch, err := decodeRecord(data)
			if err != nil {
				return fmt.Errorf("WAL of client %s: %w", name, err)
			}
			total = total.add(batch.counts)
			mf.markSeen(clientID, batch.sender, batch.seq)
		}
		mf.totals[clientID] = total
		mf.walRecords[clientID] = len(records)

		mf.resultsSync.Restore(clientID, total.processed, total.results)
		mf.imageSync.Restore(clientID, total.processed, total.images)
		slog.Info("Client state recovered", "client", clientID, "processed", total.processed,
			"results", total.results, "images", total.images, "wal_records", len(records))
	}
	return nil
}

func (mf *MetadataFilter) addBatch(clientID clientid.ID, batch counts) error {
	mf.mu.Lock()
	defer mf.mu.Unlock()

	mf.totals[clientID] = mf.totals[clientID].add(batch)
	mf.walRecords[clientID]++
	if mf.walRecords[clientID] < mf.snapshotInterval {
		return nil
	}
	if err := mf.store.Snapshot(clientID.String(), encodeSnapshot(mf.totals[clientID], mf.lastSeen[clientID])); err != nil {
		return err
	}
	mf.walRecords[clientID] = 0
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
