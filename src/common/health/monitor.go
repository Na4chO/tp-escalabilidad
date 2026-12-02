package health

import (
	"context"
	"log/slog"
	"maps"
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
// It runs inside the monitor's goroutine, so it must not call Stop on its own monitor (deadlock).
type OnDown func(name string) error

// OnPong is called with the payload of every PONG received (nil if it had none).
// Like OnDown, it runs inside the monitor's goroutine.
type OnPong func(name string, payload []byte)

type MonitorSettings struct {
	Interval    time.Duration // time between PINGs to the same node; a PONG not received before the next PING is lost
	MaxFailures int           // consecutive failed PINGs to consider the node down
	Grace       time.Duration // time without checking a node after a successful OnDown
}

// Monitor checks every target concurrently, each one in its own goroutine.
// Targets without failures are considered alive, so a node that is still booting has
// MaxFailures × Interval to answer before being considered down.
// It can be stopped and started again any number of times: the failure counters are kept.
type Monitor struct {
	targets  []Target
	settings MonitorSettings
	onDown   OnDown
	onPong   OnPong

	mu     sync.Mutex
	cancel context.CancelFunc // nil while stopped
	wg     sync.WaitGroup

	// Separate from mu: Stop holds mu while waiting for the goroutines, which update the counters
	failuresMu sync.Mutex
	failures   Failures
}

func NewMonitor(targets []Target, settings MonitorSettings, onDown OnDown) *Monitor {
	return &Monitor{targets: targets, settings: settings, onDown: onDown, failures: Failures{}}
}

// OnPong sets a callback for the payload of every PONG. Call it before Start.
func (m *Monitor) OnPong(onPong OnPong) {
	m.onPong = onPong
}

// Failures returns a copy of the counters of the targets that missed their last checks.
// Targets that answered are not in it.
func (m *Monitor) Failures() Failures {
	m.failuresMu.Lock()
	defer m.failuresMu.Unlock()
	return maps.Clone(m.failures)
}

// SetFailures replaces every counter with the given ones (targets not in it count as alive).
// A new leader watchdog calls it before Start to continue where the previous one left off.
func (m *Monitor) SetFailures(failures Failures) {
	m.failuresMu.Lock()
	defer m.failuresMu.Unlock()
	m.failures = Failures{}
	for _, target := range m.targets {
		if count := failures[target.Name]; count > 0 {
			m.failures[target.Name] = count
		}
	}
}

// Start launches the monitoring goroutines. Calling it while already running does nothing.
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
			m.watch(ctx, target)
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

func (m *Monitor) watch(ctx context.Context, target Target) {
	ticker := time.NewTicker(m.settings.Interval)
	defer ticker.Stop()

	var seq uint32
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		seq++
		payload, err := Check(target.Addr, seq, m.settings.Interval)
		if err == nil {
			if previous := m.resetFailures(target.Name); previous > 0 {
				slog.Info("Node answered again", "node", target.Name, "failures", previous)
			}
			if m.onPong != nil {
				m.onPong(target.Name, payload)
			}
			continue
		}

		failures := m.addFailure(target.Name)
		slog.Debug("Health check failed", "node", target.Name, "failures", failures, "err", err)
		if failures < m.settings.MaxFailures {
			continue
		}

		slog.Warn("Node down", "node", target.Name, "failures", failures, "last_err", err)
		if err := m.onDown(target.Name); err != nil {
			// The counter stays at MaxFailures or more: the next failed check retries onDown
			slog.Error("While handling node down", "node", target.Name, "err", err)
			continue
		}
		m.resetFailures(target.Name)

		if !sleep(ctx, m.settings.Grace) {
			return
		}
		ticker.Reset(m.settings.Interval)
	}
}

func (m *Monitor) addFailure(name string) int {
	m.failuresMu.Lock()
	defer m.failuresMu.Unlock()
	m.failures[name]++
	return m.failures[name]
}

func (m *Monitor) resetFailures(name string) int {
	m.failuresMu.Lock()
	defer m.failuresMu.Unlock()
	previous := m.failures[name]
	delete(m.failures, name)
	return previous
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
