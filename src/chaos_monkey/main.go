package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Na4chO/tp-escalabilidad/chaos_monkey/config"
	"github.com/Na4chO/tp-escalabilidad/chaos_monkey/monkey"
)

func run() int {
	cfg, err := config.NewConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	slog.Info("Chaos monkey started",
		"mode", cfg.Mode,
		"targets", len(cfg.Targets),
		"min_interval", cfg.MinInterval,
		"max_interval", cfg.MaxInterval,
		"delay", cfg.Delay,
		"massive_interval", cfg.MassiveInterval,
		"seed", cfg.Seed)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	monkey.New(cfg).Run(ctx)
	slog.Info("Chaos monkey stopped")
	return 0
}

func main() {
	os.Exit(run())
}
