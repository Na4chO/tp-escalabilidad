package main

import (
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"

	"github.com/Na4chO/tp-escalabilidad/article_processing_system/abstract_word_counter/counter"
	"github.com/Na4chO/tp-escalabilidad/common"
	"github.com/Na4chO/tp-escalabilidad/common/health"
	"github.com/Na4chO/tp-escalabilidad/common/middleware"
)

type config struct {
	instanceID   string
	instances    int
	syncStateDir string
	connSettings middleware.ConnSettings
}

func loadConfig() (config, error) {
	instanceID := os.Getenv("INSTANCE_ID")
	if instanceID == "" {
		return config{}, errors.New("INSTANCE_ID environment variable is required")
	}

	instances, err := strconv.Atoi(os.Getenv("INSTANCES"))
	if err != nil || instances < 1 {
		return config{}, errors.New("INSTANCES environment variable is required and must be a positive number")
	}

	stateDir := os.Getenv("STATE_DIR")
	if stateDir == "" {
		return config{}, errors.New("STATE_DIR environment variable is required")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return config{}, errors.New("MOM_HOST environment variable is required")
	}

	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return config{}, errors.New("MOM_PORT environment variable is required and must be a number")
	}

	return config{
		instanceID:   instanceID,
		instances:    instances,
		syncStateDir: filepath.Join(stateDir, "sync"),
		connSettings: middleware.ConnSettings{Hostname: momHost, Port: momPort},
	}, nil
}

func run() int {
	stopHealth, err := health.StartResponderFromEnv()
	if err != nil {
		slog.Error("While starting health responder", "err", err)
		return 1
	}
	defer stopHealth()

	cfg, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	batchSize, err := common.LoadBatchSize()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	wordCounter, err := counter.NewCounter(cfg.instanceID, cfg.instances, cfg.syncStateDir, cfg.connSettings, batchSize)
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
