package config

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPollInterval = 2 * time.Second
	defaultMaxFailures  = 5
	defaultReviveGrace  = 10 * time.Second
)

type Config struct {
	ID           uint8
	Peers        []string
	HealthPort   int
	ElectionPort int
	Nodes        []string
	PollInterval time.Duration
	MaxFailures  int
	ReviveGrace  time.Duration
}

func NewConfig() (*Config, error) {
	amount, err := strconv.Atoi(os.Getenv("WATCHDOG_AMOUNT"))
	if err != nil || amount < 1 || amount > math.MaxUint8 {
		return nil, fmt.Errorf("WATCHDOG_AMOUNT environment variable is required and must be a number between 1 and %d", math.MaxUint8)
	}

	id, err := strconv.Atoi(os.Getenv("ID"))
	if err != nil || id < 0 || id >= amount {
		return nil, fmt.Errorf("ID environment variable is required and must be a number between 0 and %d", amount-1)
	}

	prefix := os.Getenv("WATCHDOG_PREFIX")
	if prefix == "" {
		return nil, errors.New("WATCHDOG_PREFIX environment variable is required (watchdogs are named <prefix>_<id>)")
	}
	peers := make([]string, amount)
	for i := range amount {
		peers[i] = fmt.Sprintf("%s_%d", prefix, i)
	}

	healthPort, err := strconv.Atoi(os.Getenv("HEALTH_PORT"))
	if err != nil {
		return nil, errors.New("HEALTH_PORT environment variable is required and must be a number")
	}

	electionPort, err := strconv.Atoi(os.Getenv("ELECTION_PORT"))
	if err != nil {
		return nil, errors.New("ELECTION_PORT environment variable is required and must be a number")
	}

	nodes := parseList(os.Getenv("NODES"))
	if len(nodes) == 0 {
		return nil, errors.New("NODES environment variable is required (comma separated container names)")
	}

	cfg := &Config{
		ID:           uint8(id),
		Peers:        peers,
		HealthPort:   healthPort,
		ElectionPort: electionPort,
		Nodes:        nodes,
	}
	if cfg.PollInterval, err = durationFromEnv("POLL_INTERVAL", defaultPollInterval); err != nil {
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

func (c *Config) Name() string {
	return c.Peers[c.ID]
}
