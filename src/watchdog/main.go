package main

import (
	"log/slog"
	"os"

	"github.com/Na4chO/tp-escalabilidad/watchdog/config"
	"github.com/Na4chO/tp-escalabilidad/watchdog/watchdog"
)

func run() int {
	cfg, err := config.NewConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	w, err := watchdog.New(cfg)
	if err != nil {
		slog.Error("While creating watchdog", "err", err)
		return 1
	}

	slog.Info("Watchdog started",
		"id", cfg.ID,
		"name", cfg.Name(),
		"peers", cfg.Peers,
		"nodes", len(cfg.Nodes),
		"poll_interval", cfg.PollInterval,
		"max_failures", cfg.MaxFailures,
		"revive_grace", cfg.ReviveGrace)

	if err := w.Run(); err != nil {
		slog.Error("Watchdog stopped with error", "err", err)
		return 1
	}
	slog.Info("Watchdog stopped")
	return 0
}

func main() {
	os.Exit(run())
}
