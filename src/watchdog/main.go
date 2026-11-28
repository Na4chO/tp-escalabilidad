package main

import (
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/Na4chO/tp-escalabilidad/common/health"
	"github.com/Na4chO/tp-escalabilidad/watchdog/config"
	"github.com/Na4chO/tp-escalabilidad/watchdog/reviver"
)

func run() int {
	cfg, err := config.NewConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	// The other watchdogs will PING this one too (leader election, next phase)
	stopHealth, err := health.StartResponder(cfg.HealthPort)
	if err != nil {
		slog.Error("While starting health responder", "err", err)
		return 1
	}
	defer stopHealth()

	targets := make([]health.Target, 0, len(cfg.Nodes))
	for _, node := range cfg.Nodes {
		targets = append(targets, health.Target{Name: node, Addr: net.JoinHostPort(node, strconv.Itoa(cfg.HealthPort))})
	}
	settings := health.MonitorSettings{
		Interval:    cfg.PollInterval,
		Timeout:     cfg.PingTimeout,
		MaxFailures: cfg.MaxFailures,
		Grace:       cfg.ReviveGrace,
	}

	slog.Info("Watchdog started",
		"id", cfg.ID,
		"nodes", len(cfg.Nodes),
		"poll_interval", cfg.PollInterval,
		"ping_timeout", cfg.PingTimeout,
		"max_failures", cfg.MaxFailures,
		"revive_grace", cfg.ReviveGrace)

	monitor := health.NewMonitor(targets, settings, reviver.Docker{}.Revive)
	monitor.Start()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	sig := <-signals
	slog.Info("Shutting down", "signal", sig.String())

	monitor.Stop()
	slog.Info("Watchdog stopped")
	return 0
}

func main() {
	os.Exit(run())
}
