package main

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/abstract_word_counter/config"
	"github.com/Na4chO/tp-escalabilidad/article_processing_system/abstract_word_counter/counter"
	"github.com/Na4chO/tp-escalabilidad/common/health"
)

func run() int {
	stopHealth, err := health.StartResponderFromEnv()
	if err != nil {
		slog.Error("While starting health responder", "err", err)
		return 1
	}
	defer stopHealth()

	cfg, err := config.NewConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	wordCounter, err := counter.NewCounter(cfg)
	if err != nil {
		slog.Error("While initializing abstract word counter", "err", err)
		return 1
	}
	defer wordCounter.Close()

	go func() {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
		<-signals
		slog.Info("SIGTERM signal received")
		wordCounter.Stop()
	}()

	slog.Info("Abstract word counter running")
	if err := wordCounter.Run(); err != nil {
		slog.Error("Abstract word counter stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
