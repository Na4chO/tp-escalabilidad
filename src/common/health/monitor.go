package health

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// Target is a monitored node: Name identifies it (the container name) and Addr is its responder (host:port).
type Target struct {
	Name string
	Addr string
}

// OnDown is called when a target misses MaxFailures checks in a row.
// If it returns an error it is retried on the next failed check.
type OnDown func(name string) error

type MonitorSettings struct {
	Interval    time.Duration // time between PINGs to the same node
	Timeout     time.Duration // max wait for each PONG
	MaxFailures int           // consecutive failed PINGs to consider the node down
	Grace       time.Duration // time without checking a node after a successful OnDown
}

// Monitor checks every target concurrently, each one in its own goroutine.
// Every target starts as alive, so a node that is still booting has
// MaxFailures × Interval to answer before being considered down.
// It can be stopped and started again any number of times.
type Monitor struct {
	targets  []Target
	settings MonitorSettings
	onDown   OnDown

	mu     sync.Mutex
	cancel context.CancelFunc // nil while stopped
	wg     sync.WaitGroup
}

func NewMonitor(targets []Target, settings MonitorSettings, onDown OnDown) *Monitor {
	return &Monitor{targets: targets, settings: settings, onDown: onDown}
}

// Start launches the monitoring goroutines. Calling it while already running does nothing.
// After a Stop, every target starts again as alive with its failure count at zero.
func (m *Monitor) Start() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cancel != nil {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	for _, target := range m.targets {
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			watch(ctx, target, m.settings, m.onDown)
		}()
	}
}

// Stop ends the monitoring goroutines and waits for them to finish.
// Calling it while stopped does nothing.
func (m *Monitor) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cancel == nil {
		return
	}

	m.cancel()
	m.wg.Wait()
	m.cancel = nil
}

func watch(ctx context.Context, target Target, settings MonitorSettings, onDown OnDown) {
	ticker := time.NewTicker(settings.Interval)
	defer ticker.Stop()

	var seq uint32
	failures := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		seq++
		err := Check(target.Addr, seq, settings.Timeout)
		if err == nil {
			if failures > 0 {
				slog.Info("Node answered again", "node", target.Name, "failures", failures)
			}
			failures = 0
			continue
		}

		failures++
		slog.Debug("Health check failed", "node", target.Name, "failures", failures, "err", err)
		if failures < settings.MaxFailures {
			continue
		}

		slog.Warn("Node down", "node", target.Name, "failures", failures, "last_err", err)
		if err := onDown(target.Name); err != nil {
			// failures stays at MaxFailures: the next failed check retries onDown
			slog.Error("While handling node down", "node", target.Name, "err", err)
			continue
		}
		failures = 0

		if !sleep(ctx, settings.Grace) {
			return
		}
		ticker.Reset(settings.Interval)
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
