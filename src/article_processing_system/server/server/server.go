package server

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	articleHandler "github.com/Na4chO/tp-escalabilidad/article_processing_system/server/articlehandler"
	"github.com/Na4chO/tp-escalabilidad/article_processing_system/server/clientregistry"
	"github.com/Na4chO/tp-escalabilidad/article_processing_system/server/config"
	"github.com/Na4chO/tp-escalabilidad/common"
	clientid "github.com/Na4chO/tp-escalabilidad/common/client_id"
	"github.com/Na4chO/tp-escalabilidad/common/external"
	"github.com/Na4chO/tp-escalabilidad/common/inner"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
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

type Server struct {
	id            string
	clientTimeout time.Duration
	checkInterval time.Duration
	mu            sync.Mutex
	results       map[clientid.ID]*clientResults
	registry      *clientregistry.ClientRegistry
	handler       *articleHandler.ArticleHandler
	metadataQueue *common.PartitionedQueue[inner.Metadata]
	abstractQueue *common.PartitionedQueue[inner.Abstract]
	resultQueue   *common.PacketQueue[inner.QueryResult]
	listener      net.Listener
	running       atomic.Bool
}

func NewServer(cfg config.Config) (*Server, error) {
	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}

	resultsQueue, err := common.NewPacketQueue[inner.QueryResult](common.QueueQueryResult, connSettings, common.ResultsBatchSize)
	if err != nil {
		return nil, err
	}

	metadataQueue, err := common.NewPartitionedQueue[inner.Metadata](common.ExchangeMetadata, "server_"+cfg.ServerID, cfg.MetadataFilterCount, connSettings, cfg.BatchSize)
	if err != nil {
		resultsQueue.Close()
		return nil, err
	}

	abstractQueue, err := common.NewPartitionedQueue[inner.Abstract](common.ExchangeAbstract, "server_"+cfg.ServerID, cfg.AbstractPreprocessingCount, connSettings, cfg.BatchSize)
	if err != nil {
		resultsQueue.Close()
		metadataQueue.Close()
		return nil, err
	}

	listener, err := net.Listen("tcp", cfg.ServerHost+":"+cfg.ServerPort)
	if err != nil {
		resultsQueue.Close()
		metadataQueue.Close()
		abstractQueue.Close()
		return nil, err
	}
	handler := articleHandler.NewArticleHandler(metadataQueue, abstractQueue)
	sv := &Server{
		id:            cfg.ServerID,
		clientTimeout: cfg.ClientTimeout,
		checkInterval: cfg.TimeoutCheckInterval,
		results:       map[clientid.ID]*clientResults{},
		registry:      clientregistry.NewClientRegistry(),
		handler:       handler,
		metadataQueue: metadataQueue,
		abstractQueue: abstractQueue,
		resultQueue:   resultsQueue,
		listener:      listener,
	}
	sv.running.Store(true)
	slog.Info("Server initialized",
		"id", cfg.ServerID,
		"listen", listener.Addr().String(),
		"mom_host", cfg.MomHost,
		"mom_port", cfg.MomPort,
		"batch_size", cfg.BatchSize,
		"client_timeout", cfg.ClientTimeout,
		"timeout_check_interval", cfg.TimeoutCheckInterval)
	return sv, nil
}

func (s *Server) Run() error {
	defer s.listener.Close()

	go func() {
		err := s.resultQueue.StartConsuming(func(packet external.Packet[inner.QueryResult], ack, nack func()) {
			s.handleClientResponse(packet, ack, nack)
		})
		if err != nil {
			slog.Error("Consuming results", "err", err)
		}
	}()
	go s.handleSignals()
	stopTimeouts := make(chan struct{})
	go s.terminateInactiveClients(stopTimeouts)

	slog.Info("Accepting connections", "address", s.listener.Addr().String())

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if !s.running.Load() {
				break
			}
			return err
		}

		clientID := s.registry.Add(s.id, clientregistry.ClientState{Conn: conn})
		slog.Info("Client connected", "client", clientID, "remote", conn.RemoteAddr().String())
		go s.handleClientRequest(clientID, conn)
	}

	close(stopTimeouts)
	s.resultQueue.StopConsuming()
	var conns []net.Conn
	s.registry.WithLock(func(clients map[clientid.ID]clientregistry.ClientState) {
		for _, client := range clients {
			conns = append(conns, client.Conn)
		}
	})
	for _, conn := range conns {
		conn.Close()
	}
	s.resultQueue.Close()
	s.abstractQueue.Close()
	s.metadataQueue.Close()
	slog.Info("Server stopped")
	return nil
}

func (s *Server) handleSignals() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	sig := <-signals
	slog.Info("Shutting down", "signal", sig.String())
	s.running.Store(false)
	s.listener.Close()
}

func (s *Server) handleClientRequest(clientID clientid.ID, conn net.Conn) {
loop:
	for {
		msgType, err := external.ReadMsgType(conn)
		if err != nil {
			s.disconnectClient(clientID, err)
			return
		}
		s.registry.RefreshTimer(clientID)

		switch msgType {
		case external.Article:
			articles, err := external.ReadArticles[articleHandler.Article](conn)
			if err != nil {
				s.disconnectClient(clientID, err)
				return
			}
			s.registry.RefreshTimer(clientID)

			for _, a := range articles {
				if err := s.handler.HandleArticle(clientID, a); err != nil {
					s.disconnectClient(clientID, err)
					return
				}
			}

		case external.EndOfFile:
			if err := s.handler.HandleEOF(clientID); err != nil {
				s.disconnectClient(clientID, err)
				return
			}
			s.registry.MarkEOF(clientID)
			slog.Info("Client finished sending articles", "client", clientID)
			break loop

		default:
			s.disconnectClient(clientID, fmt.Errorf("unexpected message type %d", msgType))
			return
		}
	}
}

func (s *Server) disconnectClient(clientID clientid.ID, err error) {
	slog.Debug("Client connection failed", "client", clientID, "err", err)
	s.terminateClient(clientID, "disconnected")
	s.handler.Discard(clientID)
}

func (s *Server) terminateInactiveClients(stop <-chan struct{}) {
	ticker := time.NewTicker(s.checkInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			for _, clientID := range s.registry.Inactive(s.clientTimeout) {
				s.terminateClient(clientID, "inactivity")
			}
		}
	}
}

func (s *Server) terminateClient(clientID clientid.ID, reason string) {
	client, ok := s.registry.Get(clientID)
	if !ok || !s.registry.Remove(clientID) {
		return
	}
	if err := client.Conn.Close(); err != nil {
		slog.Debug("Closing connection", "client", clientID, "err", err)
	}
	s.mu.Lock()
	delete(s.results, clientID)
	s.mu.Unlock()

	if !s.running.Load() {
		slog.Info("Client disconnected while shutting down", "client", clientID)
		return
	}
	if err := s.metadataQueue.SendTerminate(clientID); err != nil {
		slog.Error("Sending TERMINATE to metadata", "client", clientID, "err", err)
	}
	if err := s.abstractQueue.SendTerminate(clientID); err != nil {
		slog.Error("Sending TERMINATE to abstract", "client", clientID, "err", err)
	}
	slog.Info("Client terminated", "client", clientID, "reason", reason)
}

func (s *Server) handleClientResponse(packet external.Packet[inner.QueryResult], ack func(), _ func()) {
	defer ack()
	client, finished, err := s.deliverResults(packet)
	if err != nil {
		slog.Debug("While writing query result", "client", packet.ClientID, "err", err)
		s.terminateClient(packet.ClientID, "disconnected")
		return
	}
	if finished {
		slog.Info("All queries finished", "client", packet.ClientID)
		s.finishClient(packet.ClientID, client)
	}
}

func (s *Server) deliverResults(packet external.Packet[inner.QueryResult]) (clientregistry.ClientState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	client, ok := s.registry.Get(packet.ClientID)
	if !ok {
		slog.Info("Discarding results of a client that is no longer connected", "client", packet.ClientID,
			"sender", packet.Sender, "seq", packet.Seq, "index", packet.Index)
		return client, false, nil
	}
	if s.repeated(packet) {
		slog.Info("Discarding repeated results", "client", packet.ClientID, "sender", packet.Sender, "seq", packet.Seq, "index", packet.Index)
		return client, false, nil
	}

	if packet.IsEof {
		query := s.queryProgress(packet.ClientID, packet.Payload.QueryType)
		query.eof = true
		query.total = packet.Total
		slog.Info(fmt.Sprintf("EOF query %d received (%d/%d)", packet.Payload.QueryType, s.eofsReceived(packet.ClientID), queriesCount),
			"client", packet.ClientID, "total", packet.Total)
	}
	for _, result := range packet.Items {
		if err := external.WriteQueryResult(client.Conn, result); err != nil {
			return client, false, err
		}
		s.queryProgress(packet.ClientID, result.QueryType).received++
	}
	s.markSeen(packet)
	return client, s.allQueriesDone(packet.ClientID), nil
}

func (s *Server) clientResults(clientID clientid.ID) *clientResults {
	results := s.results[clientID]
	if results == nil {
		results = &clientResults{queries: map[uint8]*queryProgress{}, lastSeen: map[string]resultID{}}
		s.results[clientID] = results
	}
	return results
}

func (s *Server) queryProgress(clientID clientid.ID, queryType uint8) *queryProgress {
	queries := s.clientResults(clientID).queries
	if queries[queryType] == nil {
		queries[queryType] = &queryProgress{}
	}
	return queries[queryType]
}

func (s *Server) eofsReceived(clientID clientid.ID) int {
	eofs := 0
	for _, query := range s.clientResults(clientID).queries {
		if query.eof {
			eofs++
		}
	}
	return eofs
}

func (s *Server) allQueriesDone(clientID clientid.ID) bool {
	queries := s.clientResults(clientID).queries
	if len(queries) < queriesCount {
		return false
	}
	for _, query := range queries {
		if !query.eof || query.received != query.total {
			return false
		}
	}
	return true
}

func (s *Server) repeated(packet external.Packet[inner.QueryResult]) bool {
	if packet.Seq == 0 {
		return false
	}
	results := s.results[packet.ClientID]
	if results == nil {
		return false
	}
	last, ok := results.lastSeen[packet.Sender]
	return ok && (packet.Seq < last.seq || packet.Seq == last.seq && packet.Index <= last.index)
}

func (s *Server) markSeen(packet external.Packet[inner.QueryResult]) {
	if packet.Seq == 0 {
		return
	}
	s.clientResults(packet.ClientID).lastSeen[packet.Sender] = resultID{seq: packet.Seq, index: packet.Index}
}

func (s *Server) finishClient(clientID clientid.ID, client clientregistry.ClientState) {
	if !s.registry.Remove(clientID) {
		return
	}
	s.mu.Lock()
	delete(s.results, clientID)
	s.mu.Unlock()
	if err := client.Conn.Close(); err != nil {
		slog.Error("Closing connection", "err", err)
	}
}
