package election

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"
)

// NoLeader is the leader while none is known (discovery or election in progress).
const NoLeader = -1

type Settings struct {
	RetryInterval      time.Duration // time between retransmissions (UDP may lose any message)
	DiscoveryAttempts  int           // WHO_IS_LEADER sent at startup before calling an election
	AnswerTimeout      time.Duration // without an ANSWER from a higher ID in this time, I win
	CoordinatorTimeout time.Duration // after an ANSWER, max wait for the COORDINATOR before retrying
	AnnounceRepeats    int           // times the winner sends COORDINATOR
}

var DefaultSettings = Settings{
	RetryInterval:      500 * time.Millisecond,
	DiscoveryAttempts:  4,
	AnswerTimeout:      2 * time.Second,
	CoordinatorTimeout: 5 * time.Second,
	AnnounceRepeats:    3,
}

type state uint8

const (
	discovering        state = iota // asking WHO_IS_LEADER
	electing                        // sent ELECTION to the higher IDs, waiting ANSWER
	waitingCoordinator              // a higher ID answered, waiting its COORDINATOR
	stable                          // leader known
)

type Elector struct {
	id       uint8
	port     int
	peers    map[uint8]string
	settings Settings

	conn       *net.UDPConn
	incoming   chan Message
	leaderDown chan uint8
	leaders    chan uint8
	quit       chan struct{}
	wg         sync.WaitGroup

	// Only touched by loop
	state       state
	round       uint32
	leader      int
	attempts    int       // WHO_IS_LEADER sent
	deadline    time.Time // end of electing / waitingCoordinator
	announceTTL int       // COORDINATOR still to resend
}

func NewElector(id uint8, port int, peers map[uint8]string, settings Settings) *Elector {
	return &Elector{
		id:         id,
		port:       port,
		peers:      peers,
		settings:   settings,
		incoming:   make(chan Message, 16),
		leaderDown: make(chan uint8, 1),
		leaders:    make(chan uint8, 1),
		quit:       make(chan struct{}),
		leader:     NoLeader,
	}
}

func (e *Elector) Start() error {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: e.port})
	if err != nil {
		return fmt.Errorf("election: listening on port %d: %w", e.port, err)
	}
	e.conn = conn

	e.wg.Add(2)
	go func() {
		defer e.wg.Done()
		e.read()
	}()
	go func() {
		defer e.wg.Done()
		e.loop()
	}()
	return nil
}

func (e *Elector) Stop() {
	close(e.quit)
	_ = e.conn.Close()
	e.wg.Wait()
	close(e.leaders) // loop already returned: nobody else sends on it
}

func (e *Elector) Leaders() <-chan uint8 {
	return e.leaders
}

func (e *Elector) LeaderDown(leader uint8) {
	select {
	case e.leaderDown <- leader:
	case <-e.quit:
	}
}

func (e *Elector) read() {
	buf := make([]byte, MsgSize+1)
	for {
		n, _, err := e.conn.ReadFromUDP(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			slog.Warn("election: read failed", "err", err)
			continue
		}
		msg, err := Decode(buf[:n])
		if err != nil || msg.From == e.id {
			continue
		}
		if _, known := e.peers[msg.From]; !known {
			continue
		}
		select {
		case e.incoming <- msg:
		case <-e.quit:
			return
		}
	}
}

func (e *Elector) loop() {
	ticker := time.NewTicker(e.settings.RetryInterval)
	defer ticker.Stop()

	e.startDiscovery()
	for {
		select {
		case <-e.quit:
			return
		case msg := <-e.incoming:
			e.handle(msg)
		case leader := <-e.leaderDown:
			if e.state == stable && e.leader == int(leader) {
				slog.Warn("Leader down, calling election", "leader", leader)
				e.startElection()
			}
		case <-ticker.C:
			e.tick()
		}
	}
}

func (e *Elector) tick() {
	switch e.state {
	case discovering:
		if e.attempts >= e.settings.DiscoveryAttempts {
			slog.Info("Nobody answered WHO_IS_LEADER, calling election")
			e.startElection()
			return
		}
		e.sendDiscovery()
	case electing:
		if time.Now().After(e.deadline) {
			e.becomeLeader()
			return
		}
		e.sendToHigher(Election)
	case waitingCoordinator:
		if time.Now().After(e.deadline) {
			slog.Warn("No COORDINATOR after ANSWER, calling election again")
			e.startElection()
		}
	case stable:
		if e.isLeader() && e.announceTTL > 0 {
			e.announceTTL--
			e.broadcast(Coordinator)
		}
	}
}

func (e *Elector) handle(msg Message) {
	if msg.Type != Coordinator && msg.Round > e.round {
		e.round = msg.Round
	}

	switch msg.Type {
	case Coordinator:
		e.handleCoordinator(msg)
	case WhoIsLeader:
		if e.isLeader() {
			e.send(msg.From, Coordinator)
		}
	case Election:
		e.send(msg.From, Answer)
		switch {
		case e.isLeader():
			// I'm alive: I reassert myself with a round ≥ theirs so they accept me
			e.announce()
		case e.state == discovering || e.state == stable:
			e.startElection()
		}
	case Answer:
		if e.state == electing {
			e.state = waitingCoordinator
			e.deadline = time.Now().Add(e.settings.CoordinatorTimeout)
		}
	}
}

func (e *Elector) handleCoordinator(msg Message) {
	if msg.Round < e.round {
		return // from an older election
	}
	if msg.Round == e.round && e.isLeader() && msg.From < e.id {
		e.announce()
		return
	}
	e.round = msg.Round
	e.state = stable
	e.setLeader(int(msg.From))
}

func (e *Elector) startDiscovery() {
	e.state = discovering
	e.attempts = 0
	e.sendDiscovery()
}

func (e *Elector) sendDiscovery() {
	e.attempts++
	e.broadcast(WhoIsLeader)
}

func (e *Elector) startElection() {
	e.round++
	e.state = electing
	e.deadline = time.Now().Add(e.settings.AnswerTimeout)
	e.setLeader(NoLeader)
	slog.Info("Election started", "round", e.round)
	if !e.hasHigherPeers() {
		e.becomeLeader()
		return
	}
	e.sendToHigher(Election)
}

func (e *Elector) becomeLeader() {
	e.state = stable
	e.setLeader(int(e.id))
	e.announce()
}

func (e *Elector) announce() {
	e.announceTTL = e.settings.AnnounceRepeats - 1
	e.broadcast(Coordinator)
}

func (e *Elector) setLeader(leader int) {
	if e.leader == leader {
		return
	}
	e.leader = leader
	if leader == NoLeader {
		return
	}
	slog.Info("Leader elected", "leader", leader, "round", e.round, "me", e.id)
	e.notify(uint8(leader))
}

func (e *Elector) notify(leader uint8) {
	select {
	case <-e.leaders:
	default:
	}
	e.leaders <- leader
}

func (e *Elector) isLeader() bool {
	return e.state == stable && e.leader == int(e.id)
}

func (e *Elector) hasHigherPeers() bool {
	for id := range e.peers {
		if id > e.id {
			return true
		}
	}
	return false
}

func (e *Elector) sendToHigher(msgType MsgType) {
	for id := range e.peers {
		if id > e.id {
			e.send(id, msgType)
		}
	}
}

func (e *Elector) broadcast(msgType MsgType) {
	for id := range e.peers {
		e.send(id, msgType)
	}
}

func (e *Elector) send(to uint8, msgType MsgType) {
	addr, err := net.ResolveUDPAddr("udp", e.peers[to])
	if err != nil {
		slog.Debug("election: peer unreachable", "peer", to, "err", err)
		return
	}
	msg := Message{Type: msgType, From: e.id, Round: e.round}
	if _, err := e.conn.WriteToUDP(msg.Encode(), addr); err != nil {
		slog.Debug("election: send failed", "peer", to, "type", msgType, "err", err)
	}
}
