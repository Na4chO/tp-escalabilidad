package persistence

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
)

const finishedFile = "finished"

// finishedOutputs is the list of the outputs of the node that already finished each client, one "<client> <output>"
// per line. A client is finished in the node once all its outputs are in the list.
type finishedOutputs struct {
	path    string
	outputs []string
	done    map[clientid.ID]map[string]bool
}

func newFinishedOutputs(dir string, outputs []string) *finishedOutputs {
	return &finishedOutputs{path: filepath.Join(dir, finishedFile), outputs: outputs, done: map[clientid.ID]map[string]bool{}}
}

// load reads the list. A last line without its newline was cut by a crash before its fsync, so it is ignored: the
// output did not finish the client and it will mark it again.
func (f *finishedOutputs) load() error {
	data, err := os.ReadFile(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}

	scanner := bufio.NewScanner(bytes.NewReader(data))
	complete := bytes.Count(data, []byte("\n"))
	for line := 0; line < complete && scanner.Scan(); line++ {
		var name, output string
		if _, err := fmt.Sscanf(scanner.Text(), "%s %s", &name, &output); err != nil {
			return fmt.Errorf("finished line %q: %w", scanner.Text(), err)
		}
		clientID, err := clientid.Parse(name)
		if err != nil {
			return err
		}
		f.set(clientID, output)
	}
	return scanner.Err()
}

func (f *finishedOutputs) has(clientID clientid.ID, output string) bool {
	return f.done[clientID][output]
}

// all tells whether every output of the node finished the client
func (f *finishedOutputs) all(clientID clientid.ID) bool {
	for _, output := range f.outputs {
		if !f.done[clientID][output] {
			return false
		}
	}
	return true
}

// mark persists that the output finished the client. Marking it again does nothing.
func (f *finishedOutputs) mark(clientID clientid.ID, output string) error {
	if f.has(clientID, output) {
		return nil
	}

	file, err := os.OpenFile(f.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(file, "%s %s\n", clientID, output); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return err
	}
	f.set(clientID, output)
	return nil
}

func (f *finishedOutputs) set(clientID clientid.ID, output string) {
	if f.done[clientID] == nil {
		f.done[clientID] = map[string]bool{}
	}
	f.done[clientID][output] = true
}

// Output is the part of the list of one output of the node, for the synchronizer that closes it
type Output[S State[S]] struct {
	clients *ClientStates[S]
	name    string
}

// Done tells whether the output already finished the client
func (o Output[S]) Done(clientID clientid.ID) bool {
	o.clients.mu.Lock()
	defer o.clients.mu.Unlock()
	return o.clients.finished.has(clientID, o.name)
}

// MarkDone persists that the output finished the client. If it was the last output of the client, its state is
// removed. Calling it again only removes what a crash left.
func (o Output[S]) MarkDone(clientID clientid.ID) error {
	return o.clients.MarkDone(clientID, o.name)
}
