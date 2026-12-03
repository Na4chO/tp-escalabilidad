package monkey

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Na4chO/tp-escalabilidad/chaos_monkey/config"
	"github.com/Na4chO/tp-escalabilidad/common/docker"
)

const watchdogGroup = "watchdog"
const aliveCheckInterval = 2 * time.Second

type Monkey struct {
	cfg    *config.Config
	groups []group
	rng    *rand.Rand
}

type victim struct {
	container string
	group     string
}

func New(cfg *config.Config) *Monkey {
	return &Monkey{
		cfg:    cfg,
		groups: groupTargets(cfg.Targets),
		rng:    rand.New(rand.NewPCG(cfg.Seed, cfg.Seed)),
	}
}

func (m *Monkey) Run(ctx context.Context) {
	for _, g := range m.groups {
		slog.Info("Target group", "group", g.name, "members", g.members)
	}

	if m.cfg.Mode == config.ModeOff {
		slog.Info("Chaos monkey is off")
		<-ctx.Done()
		return
	}

	slog.Info("Waiting before the first kill", "delay", m.cfg.Delay)
	if !sleep(ctx, m.cfg.Delay) {
		return
	}

	switch m.cfg.Mode {
	case config.ModeInterval:
		m.runInterval(ctx)
	case config.ModeMassive:
		m.runMassive(ctx)
	}
}

func (m *Monkey) runInterval(ctx context.Context) {
	for {
		m.killOne()
		if !sleep(ctx, m.nextInterval()) {
			return
		}
	}
}

func (m *Monkey) nextInterval() time.Duration {
	return m.randomBetween(m.cfg.MinInterval, m.cfg.MaxInterval)
}

func (m *Monkey) randomBetween(min, max time.Duration) time.Duration {
	return min + time.Duration(m.rng.Int64N(int64(max-min)+1))
}

func (m *Monkey) killOne() {
	for _, i := range m.rng.Perm(len(m.groups)) {
		g := m.groups[i]
		alive := aliveMembers(g, m.cfg.HealthPort, m.cfg.PingTimeout)
		if len(alive) <= keepAlive(g) {
			continue
		}

		victim := alive[m.rng.IntN(len(alive))]
		if err := docker.Kill(victim); err != nil {
			slog.Error("While killing", "container", victim, "err", err)
			return
		}
		slog.Info("Killed", "container", victim, "group", g.name, "alive_before", len(alive))
		return
	}
	slog.Warn("No group has members that can be killed, nothing was killed")
}

func (m *Monkey) runMassive(ctx context.Context) {
	for {
		m.runMassiveCrash()
		if !m.waitAllAlive(ctx) {
			return
		}
		slog.Info("Waiting before the next massive crash", "interval", m.cfg.MassiveInterval)
		if !sleep(ctx, m.cfg.MassiveInterval) {
			return
		}
	}
}

func (m *Monkey) waitAllAlive(ctx context.Context) bool {
	start := time.Now()
	for {
		dead := 0
		for _, g := range m.groups {
			dead += len(g.members) - len(aliveMembers(g, m.cfg.HealthPort, m.cfg.PingTimeout))
		}
		if dead == 0 {
			slog.Info("All targets are alive again", "after", time.Since(start).Round(time.Second))
			return true
		}
		if !sleep(ctx, aliveCheckInterval) {
			return false
		}
	}
}

func (m *Monkey) runMassiveCrash() {
	var victims []victim
	for _, g := range m.groups {
		alive := aliveMembers(g, m.cfg.HealthPort, m.cfg.PingTimeout)
		if len(alive) == 0 {
			slog.Warn("No alive members, skipping group", "group", g.name)
			continue
		}

		survivor := -1
		if keepAlive(g) > 0 {
			survivor = m.rng.IntN(len(alive))
			slog.Info("Survivor", "container", alive[survivor], "group", g.name)
		}
		for i, member := range alive {
			if i != survivor {
				victims = append(victims, victim{container: member, group: g.name})
			}
		}
	}

	killed := make([]bool, len(victims))
	var wg sync.WaitGroup
	for i, v := range victims {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := docker.Kill(v.container); err != nil {
				slog.Error("While killing", "container", v.container, "err", err)
				return
			}
			slog.Info("Killed", "container", v.container, "group", v.group)
			killed[i] = true
		}()
	}
	wg.Wait()

	count := 0
	for _, ok := range killed {
		if ok {
			count++
		}
	}
	slog.Info("Massive crash done", "killed", count, "failed", len(victims)-count)
}

func keepAlive(g group) int {
	if g.name == watchdogGroup {
		return 1
	}
	return 0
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
