package watchdog

import (
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/Na4chO/tp-escalabilidad/common/health"
	"github.com/Na4chO/tp-escalabilidad/watchdog/config"
	"github.com/Na4chO/tp-escalabilidad/watchdog/election"
	"github.com/Na4chO/tp-escalabilidad/watchdog/reviver"
)

// Watchdog has two monitors and switches between them according to the elected leader:
//   - nodesMonitor: the pipeline nodes and the other watchdogs, reviving them. Created once and only
//     running while this watchdog is the leader. Its counters travel in every PONG of the leader.
//   - leader: only the elected leader. Running while this watchdog is a follower and recreated
//     when the leader changes. Each PONG overwrites the counters of the (stopped) nodesMonitor and,
//     if the leader stops answering, it reports it to the elector. So when a follower wins, its
//     nodesMonitor starts from the leader's last counters instead of starting over.
type Watchdog struct {
	cfg          *config.Config
	settings     health.MonitorSettings
	elector      *election.Elector
	nodesMonitor *health.Monitor

	// Leader changes notified by the elector: only the latest one matters
	pendingMu     sync.Mutex
	pending       uint8
	leaderChanged chan struct{}

	// Only touched by the role goroutine
	leader        int
	leaderMonitor *health.Monitor // nil while this watchdog is the leader

	// Read by the health responder goroutine (payload), written by the role goroutine
	leading atomic.Bool
}

func New(cfg *config.Config) (*Watchdog, error) {
	w := &Watchdog{
		cfg: cfg,
		settings: health.MonitorSettings{
			Interval:    cfg.PollInterval,
			MaxFailures: cfg.MaxFailures,
			Grace:       cfg.ReviveGrace,
		},
		leaderChanged: make(chan struct{}, 1),
		leader:        election.NoLeader,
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
	w.nodesMonitor = health.NewMonitor(targets, w.settings, reviver.Docker{}.Revive)

	peers := map[uint8]string{}
	for i, name := range cfg.Peers {
		if uint8(i) != cfg.ID {
			peers[uint8(i)] = net.JoinHostPort(name, strconv.Itoa(cfg.ElectionPort))
		}
	}
	elector, err := election.NewElector(cfg.ID, cfg.ElectionPort, peers, election.DefaultSettings, w.onLeader)
	if err != nil {
		return nil, err
	}
	w.elector = elector
	return w, nil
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

	roleDone := make(chan struct{})
	go func() {
		defer close(roleDone)
		w.handleLeaderChanges()
	}()
	w.elector.Start()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	sig := <-signals
	slog.Info("Shutting down", "signal", sig.String())

	w.elector.Stop() // after this, no more leader changes
	close(w.leaderChanged)
	<-roleDone

	w.nodesMonitor.Stop()
	if w.leaderMonitor != nil {
		w.leaderMonitor.Stop()
	}
	return nil
}

// onLeader runs inside the elector's goroutine: it only leaves the new leader and
// signals the role goroutine, never blocking (switching roles may take a while).
func (w *Watchdog) onLeader(leader uint8) {
	w.pendingMu.Lock()
	w.pending = leader
	w.pendingMu.Unlock()

	select {
	case w.leaderChanged <- struct{}{}:
	default: // a change is already signaled; it will read the latest leader
	}
}

func (w *Watchdog) handleLeaderChanges() {
	for range w.leaderChanged {
		w.pendingMu.Lock()
		leader := w.pending
		w.pendingMu.Unlock()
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
