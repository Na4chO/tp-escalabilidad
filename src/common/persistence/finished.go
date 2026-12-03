package persistence

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
)

const (
	finishedFile         = "finished"
	finishedSnapshotFile = "finished.snapshot"
	finishedCompactEvery = 256
)

type finishedOutputs struct {
	dir     string
	outputs []string
	// owned tells whether the clients of the node can come to this instance. The ones that cannot are never marked
	// here, so the seq of the finished clients skips them. nil means every client can.
	owned    func(clientid.ID) bool
	partial  map[clientid.ID]map[string]bool
	closed   map[string]*closedSeqs
	logLines int
}

// closedSeqs are the finished clients of one server: every seq up to upTo, and the ones in after
type closedSeqs struct {
	upTo  uint32
	after map[uint32]bool
}

func newFinishedOutputs(dir string, outputs []string, owned func(clientid.ID) bool) *finishedOutputs {
	return &finishedOutputs{
		dir:     dir,
		outputs: outputs,
		owned:   owned,
		partial: map[clientid.ID]map[string]bool{},
		closed:  map[string]*closedSeqs{},
	}
}

// load reads the snapshot and then the log on top of it. A last line of the log without its newline was cut by a
// crash before its fsync, so it is removed: the output did not finish the client and it will mark it again.
func (f *finishedOutputs) load() error {
	if err := f.loadSnapshot(); err != nil {
		return fmt.Errorf("finished snapshot: %w", err)
	}

	data, err := os.ReadFile(f.logPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	valid := bytes.LastIndexByte(data, '\n') + 1
	if valid < len(data) {
		if err := os.Truncate(f.logPath(), int64(valid)); err != nil {
			return fmt.Errorf("removing cut line of the finished log: %w", err)
		}
	}
	scanner := bufio.NewScanner(bytes.NewReader(data[:valid]))
	for scanner.Scan() {
		var name, output string
		if _, err := fmt.Sscanf(scanner.Text(), "%s %s", &name, &output); err != nil {
			return fmt.Errorf("finished line %q: %w", scanner.Text(), err)
		}
		clientID, err := clientid.Parse(name)
		if err != nil {
			return err
		}
		f.set(clientID, output)
		f.logLines++
	}
	return scanner.Err()
}

func (f *finishedOutputs) has(clientID clientid.ID, output string) bool {
	return f.isClosed(clientID) || f.partial[clientID][output]
}

// all tells whether every output of the node finished the client
func (f *finishedOutputs) all(clientID clientid.ID) bool {
	return len(f.outputs) == 0 || f.isClosed(clientID)
}

// mark persists that the outputs finished the client. The ones already marked are skipped.
func (f *finishedOutputs) mark(clientID clientid.ID, outputs ...string) error {
	var lines []byte
	var marked []string
	for _, output := range outputs {
		if f.has(clientID, output) || slices.Contains(marked, output) {
			continue
		}
		lines = fmt.Appendf(lines, "%s %s\n", clientID, output)
		marked = append(marked, output)
	}
	if len(marked) == 0 {
		return nil
	}

	if err := appendFile(f.logPath(), lines); err != nil {
		return err
	}
	for _, output := range marked {
		f.set(clientID, output)
	}
	f.logLines += len(marked)
	if f.logLines < finishedCompactEvery {
		return nil
	}
	return f.compact()
}

// set records that the output finished the client. Once all the outputs did, the client joins the finished ones of
// its server. Outputs that the node does not have are ignored: older logs mark terminated clients with one.
func (f *finishedOutputs) set(clientID clientid.ID, output string) {
	if f.isClosed(clientID) || !slices.Contains(f.outputs, output) {
		return
	}
	if f.partial[clientID] == nil {
		f.partial[clientID] = map[string]bool{}
	}
	f.partial[clientID][output] = true
	if len(f.partial[clientID]) < len(f.outputs) {
		return
	}
	delete(f.partial, clientID)
	f.close(clientID)
}

func (f *finishedOutputs) isClosed(clientID clientid.ID) bool {
	seqs := f.closed[clientID.Server]
	return seqs != nil && (clientID.Seq <= seqs.upTo || seqs.after[clientID.Seq])
}

func (f *finishedOutputs) close(clientID clientid.ID) {
	seqs := f.closed[clientID.Server]
	if seqs == nil {
		seqs = &closedSeqs{after: map[uint32]bool{}}
		f.closed[clientID.Server] = seqs
	}
	seqs.after[clientID.Seq] = true
	f.advance(clientID.Server, seqs)
}

// advance moves upTo over the next seqs that are finished. The ones of clients that cannot come to this instance are
// skipped only while there is a finished one after them, so it stops at the first seq that can still come.
func (f *finishedOutputs) advance(server string, seqs *closedSeqs) {
	for len(seqs.after) > 0 && seqs.upTo < ^uint32(0) {
		next := seqs.upTo + 1
		switch {
		case seqs.after[next]:
			delete(seqs.after, next)
		case f.owned != nil && !f.owned(clientid.ID{Server: server, Seq: next}):
		default:
			return
		}
		seqs.upTo = next
	}
}

// compact replaces the log by a snapshot of what it holds. If the node crashes after writing the snapshot and before
// emptying the log, the log is read again on top of it, which changes nothing.
func (f *finishedOutputs) compact() error {
	if err := writeFile(f.snapshotPath()+".tmp", f.encodeSnapshot()); err != nil {
		return err
	}
	if err := os.Rename(f.snapshotPath()+".tmp", f.snapshotPath()); err != nil {
		return err
	}
	if err := os.Truncate(f.logPath(), 0); err != nil {
		return err
	}
	f.logLines = 0
	return nil
}

// encodeSnapshot writes a "closed <server> <upTo> <seq>..." line for the finished clients of each server and a
// "partial <client> <output>" line for each output that finished a client that is not finished yet
func (f *finishedOutputs) encodeSnapshot() []byte {
	var data []byte
	for server, seqs := range f.closed {
		data = fmt.Appendf(data, "closed %s %d", server, seqs.upTo)
		for seq := range seqs.after {
			data = fmt.Appendf(data, " %d", seq)
		}
		data = append(data, '\n')
	}
	for clientID, outputs := range f.partial {
		for output := range outputs {
			data = fmt.Appendf(data, "partial %s %s\n", clientID, output)
		}
	}
	return data
}

func (f *finishedOutputs) loadSnapshot() error {
	data, err := os.ReadFile(f.snapshotPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for line := range strings.Lines(string(data)) {
		fields := strings.Fields(line)
		switch {
		case len(fields) >= 3 && fields[0] == "closed":
			seqs, err := decodeClosed(fields[2:])
			if err != nil {
				return fmt.Errorf("line %q: %w", line, err)
			}
			f.closed[fields[1]] = seqs
		case len(fields) == 3 && fields[0] == "partial":
			clientID, err := clientid.Parse(fields[1])
			if err != nil {
				return err
			}
			f.set(clientID, fields[2])
		default:
			return fmt.Errorf("malformed line %q", line)
		}
	}
	return nil
}

func decodeClosed(fields []string) (*closedSeqs, error) {
	seqs := &closedSeqs{after: map[uint32]bool{}}
	for i, field := range fields {
		seq, err := strconv.ParseUint(field, 10, 32)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			seqs.upTo = uint32(seq)
		} else {
			seqs.after[uint32(seq)] = true
		}
	}
	return seqs, nil
}

func (f *finishedOutputs) logPath() string {
	return filepath.Join(f.dir, finishedFile)
}

func (f *finishedOutputs) snapshotPath() string {
	return filepath.Join(f.dir, finishedSnapshotFile)
}
