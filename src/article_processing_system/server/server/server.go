package server

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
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

type Server struct {
	id            string
	clientTimeout time.Duration
	checkInterval time.Duration
	writeTimeout  time.Duration
	connSettings  middleware.ConnSettings
	registry      *clientregistry.ClientRegistry
	handler       *articleHandler.ArticleHandler
	metadataQueue *common.PartitionedQueue[inner.Metadata]
	abstractQueue *common.PartitionedQueue[inner.Abstract]
	listener      net.Listener
	running       atomic.Bool
}

func NewServer(cfg config.Config) (*Server, error) {
	connSettings := middleware.ConnSettings{Hostname: cfg.MomHost, Port: cfg.MomPort}

	metadataQueue, err := common.NewPartitionedQueue[inner.Metadata](common.ExchangeMetadata, "server_"+cfg.ServerID, cfg.MetadataFilterCount, connSettings, cfg.BatchSize)
	if err != nil {
		return nil, err
	}

	abstractQueue, err := common.NewPartitionedQueue[inner.Abstract](common.ExchangeAbstract, "server_"+cfg.ServerID, cfg.AbstractPreprocessingCount, connSettings, cfg.BatchSize)
	if err != nil {
		metadataQueue.Close()
		return nil, err
	}

	listener, err := net.Listen("tcp", cfg.ServerHost+":"+cfg.ServerPort)
	if err != nil {
		metadataQueue.Close()
		abstractQueue.Close()
		return nil, err
	}
	handler := articleHandler.NewArticleHandler(metadataQueue, abstractQueue)
	sv := &Server{
		id:            cfg.ServerID,
		clientTimeout: cfg.ClientTimeout,
		checkInterval: cfg.TimeoutCheckInterval,
		writeTimeout:  cfg.ClientWriteTimeout,
		connSettings:  connSettings,
		registry:      clientregistry.NewClientRegistry(),
		handler:       handler,
		metadataQueue: metadataQueue,
		abstractQueue: abstractQueue,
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
		"timeout_check_interval", cfg.TimeoutCheckInterval,
		"client_write_timeout", cfg.ClientWriteTimeout)
	return sv, nil
}

func (s *Server) Run() error {
	defer s.listener.Close()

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

		// The queue of its results exists before reading anything from the client, so none of them is dropped
		clientID := s.registry.NewID(s.id)
		results, err := common.NewClientConsumer[inner.QueryResult](common.ExchangeQueryResults, clientID, s.connSettings)
		if err != nil {
			slog.Error("Creating the results queue of the client, rejecting it", "client", clientID, "err", err)
			conn.Close()
			continue
		}
		s.registry.Add(clientID, clientregistry.ClientState{Conn: conn, Results: results})
		slog.Info("Client connected", "client", clientID, "remote", conn.RemoteAddr().String())
		go s.deliverResults(clientID, conn, results)
		go s.handleClientRequest(clientID, conn)
	}

	close(stopTimeouts)
	var clients []clientregistry.ClientState
	s.registry.WithLock(func(registered map[clientid.ID]clientregistry.ClientState) {
		for _, client := range registered {
			clients = append(clients, client)
		}
	})
	for _, client := range clients {
		client.Conn.Close()
		client.Results.Close()
	}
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
	client, ok := s.registry.Remove(clientID)
	if !ok {
		return
	}
	s.closeClient(clientID, client)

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
