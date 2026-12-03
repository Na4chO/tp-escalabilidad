package health

import (
	"context"
	"log/slog"
	"maps"
	"sync"
	"time"
)

type Target struct {
	Name string
	Addr string
}

type OnDown func(name string) error

type OnPong func(name string, payload []byte)

type MonitorSettings struct {
	Interval    time.Duration
	MaxFailures int
	Grace       time.Duration
}

type Monitor struct {
	targets  []Target
	settings MonitorSettings
	onDown   OnDown
	onPong   OnPong

	mu     sync.Mutex
	cancel context.CancelFunc
	wg     sync.WaitGroup

	failuresMu sync.Mutex
	failures   Failures
}

func NewMonitor(targets []Target, settings MonitorSettings, onDown OnDown) *Monitor {
	return &Monitor{targets: targets, settings: settings, onDown: onDown, failures: Failures{}}
}

func (m *Monitor) OnPong(onPong OnPong) {
	m.onPong = onPong
}

func (m *Monitor) Failures() Failures {
	m.failuresMu.Lock()
	defer m.failuresMu.Unlock()
	return maps.Clone(m.failures)
}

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
