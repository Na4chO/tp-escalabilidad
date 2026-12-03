package persistence

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

const _HEADER_SIZE = 4

type Store struct {
	dir         string
	mu          sync.Mutex
	generations map[string]uint64
}

func NewStore(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("creating state directory: %w", err)
	}
	return &Store{dir: dir, generations: map[string]uint64{}}, nil
}

func (s *Store) Clients() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var clients []string
	for _, entry := range entries {
		if entry.IsDir() {
			clients = append(clients, entry.Name())
		}
	}
	return clients, nil
}

func (s *Store) Load(client string) ([]byte, [][]byte, error) {
	var generation uint64
	snapshot, err := os.ReadFile(s.snapshotPath(client))
	switch {
	case errors.Is(err, os.ErrNotExist):
		snapshot = nil
	case err != nil:
		return nil, nil, err
	case len(snapshot) < 8:
		return nil, nil, fmt.Errorf("snapshot of %s is too short", client)
	default:
		generation = binary.LittleEndian.Uint64(snapshot)
		snapshot = snapshot[8:]
	}

	s.mu.Lock()
	s.generations[client] = generation
	s.mu.Unlock()

	walPath := s.walPath(client, generation)
	data, err := os.ReadFile(walPath)
	if errors.Is(err, os.ErrNotExist) {
		return snapshot, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}

	records, valid := decode(data)
	if valid < len(data) {
		if err := os.Truncate(walPath, int64(valid)); err != nil {
			return nil, nil, err
		}
	}
	return snapshot, records, nil
}

func (s *Store) Append(client string, record []byte) error {
	if err := os.MkdirAll(filepath.Join(s.dir, client), 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(s.walPath(client, s.generation(client)), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()

	data := make([]byte, _HEADER_SIZE, _HEADER_SIZE+len(record))
	binary.LittleEndian.PutUint32(data, uint32(len(record)))
	if _, err := file.Write(append(data, record...)); err != nil {
		return err
	}
	return file.Sync()
}

func (s *Store) Snapshot(client string, state []byte) error {
	previous := s.generation(client)
	generation := previous + 1

	data := binary.LittleEndian.AppendUint64(nil, generation)
	if err := writeFile(s.snapshotPath(client)+".tmp", append(data, state...)); err != nil {
		return err
	}
	if err := os.Rename(s.snapshotPath(client)+".tmp", s.snapshotPath(client)); err != nil {
		return err
	}

	s.mu.Lock()
	s.generations[client] = generation
	s.mu.Unlock()

	if err := os.Remove(s.walPath(client, previous)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (s *Store) Remove(client string) error {
	s.mu.Lock()
	delete(s.generations, client)
	s.mu.Unlock()
	return os.RemoveAll(filepath.Join(s.dir, client))
}

func (s *Store) generation(client string) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.generations[client]
}

func (s *Store) snapshotPath(client string) string {
	return filepath.Join(s.dir, client, "snapshot")
}

func (s *Store) walPath(client string, generation uint64) string {
	return filepath.Join(s.dir, client, fmt.Sprintf("wal-%d", generation))
}

func writeFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

func appendFile(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		return errors.Join(err, file.Close())
	}
	return errors.Join(file.Sync(), file.Close())
}

func decode(data []byte) ([][]byte, int) {
	var records [][]byte
	valid := 0
	for len(data)-valid >= _HEADER_SIZE {
		size := int(binary.LittleEndian.Uint32(data[valid:]))
		start := valid + _HEADER_SIZE
		if size > len(data)-start {
			break
		}
		records = append(records, data[start:start+size])
		valid = start + size
	}
	return records, valid
}
