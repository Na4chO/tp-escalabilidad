package server

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"time"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/server/clientregistry"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
)

const queriesCount = 5

type queryProgress struct {
	received uint32
	total    uint32
	eof      bool
}

type resultID struct {
	seq   uint64
	index uint32
}

type clientResults struct {
	queries  map[uint8]*queryProgress
	lastSeen map[string]resultID
}

func newClientResults() *clientResults {
	return &clientResults{queries: map[uint8]*queryProgress{}, lastSeen: map[string]resultID{}}
}

func (s *Server) deliverResults(clientID clientid.ID, conn net.Conn, results *common.PacketQueue[inner.QueryResult]) {
	progress := newClientResults()
	err := results.StartConsuming(func(packet external.Packet[inner.QueryResult], ack func(), _ func()) {
		if progress.repeated(packet) {
			slog.Info("Discarding repeated results", "client", clientID, "sender", packet.Sender, "seq", packet.Seq, "index", packet.Index)
			ack()
			return
		}
		if err := s.writeResults(conn, packet.Items); err != nil {
			slog.Debug("While writing query results", "client", clientID, "err", err)
			reason := "disconnected"
			if errors.Is(err, os.ErrDeadlineExceeded) {
				reason = "write timeout"
			}
			s.terminateClient(clientID, reason)
			return
		}
		progress.record(clientID, packet)
		ack()

		if progress.allQueriesDone() {
			slog.Info("All queries finished", "client", clientID)
			s.finishClient(clientID)
		}
	})
	if _, registered := s.registry.Get(clientID); registered && s.running.Load() {
		slog.Error("Consuming the results of the client", "client", clientID, "err", err)
		s.terminateClient(clientID, "results queue failed")
	}
}

func (s *Server) writeResults(conn net.Conn, results []inner.QueryResult) error {
	if len(results) == 0 {
		return nil
	}
	if err := conn.SetWriteDeadline(time.Now().Add(s.writeTimeout)); err != nil {
		return err
	}
	for _, result := range results {
		if err := external.WriteQueryResult(conn, result); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) finishClient(clientID clientid.ID) {
	client, ok := s.registry.Remove(clientID)
	if !ok {
		return
	}
	s.closeClient(clientID, client)
}

func (s *Server) closeClient(clientID clientid.ID, client clientregistry.ClientState) {
	if err := client.Conn.Close(); err != nil {
		slog.Debug("Closing connection", "client", clientID, "err", err)
	}
	if err := client.Results.Close(); err != nil {
		slog.Error("Closing the results queue", "client", clientID, "err", err)
	}
}

func (r *clientResults) record(clientID clientid.ID, packet external.Packet[inner.QueryResult]) {
	if packet.IsEof {
		query := r.query(packet.Payload.QueryType)
		query.eof = true
		query.total = packet.Total
		slog.Info(fmt.Sprintf("EOF query %d received (%d/%d)", packet.Payload.QueryType, r.eofsReceived(), queriesCount),
			"client", clientID, "total", packet.Total)
	}
	for _, result := range packet.Items {
		r.query(result.QueryType).received++
	}
	if packet.Seq != 0 {
		r.lastSeen[packet.Sender] = resultID{seq: packet.Seq, index: packet.Index}
	}
}

func (r *clientResults) repeated(packet external.Packet[inner.QueryResult]) bool {
	if packet.Seq == 0 {
		return false
	}
	last, ok := r.lastSeen[packet.Sender]
	return ok && (packet.Seq < last.seq || packet.Seq == last.seq && packet.Index <= last.index)
}

func (r *clientResults) query(queryType uint8) *queryProgress {
	if r.queries[queryType] == nil {
		r.queries[queryType] = &queryProgress{}
	}
	return r.queries[queryType]
}

func (r *clientResults) eofsReceived() int {
	eofs := 0
	for _, query := range r.queries {
		if query.eof {
			eofs++
		}
	}
	return eofs
}

func (r *clientResults) allQueriesDone() bool {
	if len(r.queries) < queriesCount {
		return false
	}
	for _, query := range r.queries {
		if !query.eof || query.received != query.total {
			return false
		}
	}
	return true
}
