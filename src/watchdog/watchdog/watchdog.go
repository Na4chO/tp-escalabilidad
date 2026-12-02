package watchdog

import (
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"

	"github.com/Na4chO/tp-escalabilidad/common/docker"
	"github.com/Na4chO/tp-escalabilidad/common/health"
	"github.com/Na4chO/tp-escalabilidad/watchdog/config"
	"github.com/Na4chO/tp-escalabilidad/watchdog/election"
)

type Watchdog struct {
	cfg          *config.Config
	settings     health.MonitorSettings
	elector      *election.Elector
	nodesMonitor *health.Monitor

	leader        int
	leaderMonitor *health.Monitor

	leading atomic.Bool
}

func New(cfg *config.Config) *Watchdog {
	w := &Watchdog{
		cfg: cfg,
		settings: health.MonitorSettings{
			Interval:    cfg.PollInterval,
			MaxFailures: cfg.MaxFailures,
			Grace:       cfg.ReviveGrace,
		},
		leader: election.NoLeader,
	}

	targets := make([]health.Target, 0, len(cfg.Nodes)+len(cfg.Peers)-1)
	for _, node := range cfg.Nodes {
		targets = append(targets, w.target(node))
	}
	for i, peer := range cfg.Peers {
		if uint8(i) != cfg.ID {
			targets = append(targets, w.target(peer))
		}
	}
	w.nodesMonitor = health.NewMonitor(targets, w.settings, revive)

	peers := map[uint8]string{}
	for i, name := range cfg.Peers {
		if uint8(i) != cfg.ID {
			peers[uint8(i)] = net.JoinHostPort(name, strconv.Itoa(cfg.ElectionPort))
		}
	}
	w.elector = election.NewElector(cfg.ID, cfg.ElectionPort, peers, election.DefaultSettings)
	return w
}

func (w *Watchdog) Run() error {
	stopHealth, err := health.StartResponderWithPayload(w.cfg.HealthPort, w.payload)
	if err != nil {
		return fmt.Errorf("starting health responder: %w", err)
	}
	defer func() {
		if err := stopHealth(); err != nil {
			slog.Warn("While stopping health responder", "err", err)
		}
	}()

	if err := w.elector.Start(); err != nil {
		return err
	}
	roleDone := make(chan struct{})
	go func() {
		defer close(roleDone)
		w.handleLeaderChanges()
	}()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	sig := <-signals
	slog.Info("Shutting down", "signal", sig.String())

	w.elector.Stop()
	<-roleDone

	w.nodesMonitor.Stop()
	if w.leaderMonitor != nil {
		w.leaderMonitor.Stop()
	}
	return nil
}

func (w *Watchdog) handleLeaderChanges() {
	for leader := range w.elector.Leaders() {
		w.switchRole(int(leader))
	}
}

func (w *Watchdog) switchRole(leader int) {
	previous := w.leader
	if leader == previous {
		return
	}
	w.leader = leader

	if leader == int(w.cfg.ID) {
		w.lead(previous)
	} else {
		w.follow(uint8(leader))
	}
}

func (w *Watchdog) lead(previousLeader int) {
	w.stopLeaderMonitor()

	failures := w.nodesMonitor.Failures()
	if previousLeader != election.NoLeader {
		name := w.cfg.Peers[previousLeader]
		failures[name] = max(failures[name], w.cfg.MaxFailures)
		w.nodesMonitor.SetFailures(failures)
	}

	slog.Info("I'm the leader: monitoring nodes and watchdogs", "inherited_failures", failures)
	w.leading.Store(true)
	w.nodesMonitor.Start()
}

func (w *Watchdog) follow(leader uint8) {
	w.leading.Store(false)
	w.nodesMonitor.Stop()
	w.stopLeaderMonitor()

	slog.Info("I'm a follower: monitoring the leader", "leader", w.cfg.Peers[leader])
	onDown := func(string) error {
		w.elector.LeaderDown(leader)
		return nil
	}
	w.leaderMonitor = health.NewMonitor([]health.Target{w.target(w.cfg.Peers[leader])}, w.settings, onDown)
	w.leaderMonitor.OnPong(w.updateNodesFailures)
	w.leaderMonitor.Start()
}

func (w *Watchdog) stopLeaderMonitor() {
	if w.leaderMonitor != nil {
		w.leaderMonitor.Stop()
		w.leaderMonitor = nil
	}
}

func (w *Watchdog) updateNodesFailures(leader string, payload []byte) {
	failures, err := health.DecodeFailures(payload)
	if err != nil {
		slog.Warn("Discarding leader state", "leader", leader, "err", err)
		return
	}

	if !maps.Equal(w.nodesMonitor.Failures(), failures) {
		slog.Info("Leader state updated", "leader", leader, "failures", failures)
	}
	w.nodesMonitor.SetFailures(failures)
}

func (w *Watchdog) payload() []byte {
	if !w.leading.Load() {
		return nil
	}
	return health.EncodeFailures(w.nodesMonitor.Failures())
}

func (w *Watchdog) target(name string) health.Target {
	return health.Target{Name: name, Addr: net.JoinHostPort(name, strconv.Itoa(w.cfg.HealthPort))}
}

func revive(name string) error {
	if err := docker.Start(name); err != nil {
		return err
	}
	slog.Info("Node revived", "node", name)
	return nil
}
