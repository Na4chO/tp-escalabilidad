package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPollInterval = 2 * time.Second
	defaultPingTimeout  = time.Second
	defaultMaxFailures  = 5
	defaultReviveGrace  = 10 * time.Second
)

type Config struct {
	ID           string
	HealthPort   int
	Nodes        []string
	PollInterval time.Duration
	PingTimeout  time.Duration
	MaxFailures  int
	ReviveGrace  time.Duration
}

func NewConfig() (*Config, error) {
	id := os.Getenv("WATCHDOG_ID")
	if id == "" {
		return nil, errors.New("WATCHDOG_ID environment variable is required")
	}

	healthPort, err := strconv.Atoi(os.Getenv("HEALTH_PORT"))
	if err != nil {
		return nil, errors.New("HEALTH_PORT environment variable is required and must be a number")
	}

	nodes := parseList(os.Getenv("NODES"))
	if len(nodes) == 0 {
		return nil, errors.New("NODES environment variable is required (comma separated container names)")
	}

	cfg := &Config{
		ID:         id,
		HealthPort: healthPort,
		Nodes:      nodes,
	}
	if cfg.PollInterval, err = durationFromEnv("POLL_INTERVAL", defaultPollInterval); err != nil {
		return nil, err
	}
	if cfg.PingTimeout, err = durationFromEnv("PING_TIMEOUT", defaultPingTimeout); err != nil {
		return nil, err
	}
	if cfg.ReviveGrace, err = durationFromEnv("REVIVE_GRACE", defaultReviveGrace); err != nil {
		return nil, err
	}
	if cfg.MaxFailures, err = intFromEnv("MAX_FAILURES", defaultMaxFailures); err != nil {
		return nil, err
	}
	return cfg, nil
}

func parseList(value string) []string {
	var items []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}
	return items
}

func durationFromEnv(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration (e.g. 2s), got %q", name, value)
	}
	return d, nil
}

func intFromEnv(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a positive number, got %q", name, value)
	}
	return n, nil
}
