package config

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

type Mode string

const (
	ModeOff      Mode = "off"
	ModeInterval Mode = "interval"
	ModeMassive  Mode = "massive"
)

const (
	defaultMinInterval     = 10 * time.Second
	defaultMaxInterval     = 15 * time.Second
	defaultDelay           = 20 * time.Second
	defaultMassiveInterval = time.Minute
	defaultPingTimeout     = time.Second
)

type Config struct {
	Mode            Mode
	Targets         []string
	MinInterval     time.Duration
	MaxInterval     time.Duration
	Delay           time.Duration
	MassiveInterval time.Duration
	Seed            uint64
	HealthPort      int
	PingTimeout     time.Duration
}

func NewConfig() (*Config, error) {
	mode := Mode(os.Getenv("CHAOS_MODE"))
	if mode == "" {
		mode = ModeOff
	}
	if mode != ModeOff && mode != ModeInterval && mode != ModeMassive {
		return nil, fmt.Errorf("CHAOS_MODE must be off, interval or massive, got %q", mode)
	}

	healthPort, err := strconv.Atoi(os.Getenv("HEALTH_PORT"))
	if err != nil {
		return nil, errors.New("HEALTH_PORT environment variable is required and must be a number")
	}

	excludedNodes := parseList(os.Getenv("CHAOS_EXCLUDE"))
	var targets []string
	for _, target := range parseList(os.Getenv("CHAOS_TARGETS")) {
		if !slices.Contains(excludedNodes, target) {
			targets = append(targets, target)
		}
	}
	if mode != ModeOff && len(targets) == 0 {
		return nil, errors.New("CHAOS_TARGETS environment variable is required (comma separated container names) and can't be all excluded by CHAOS_EXCLUDE")
	}

	cfg := &Config{Mode: mode, Targets: targets, HealthPort: healthPort}

	if cfg.MinInterval, err = durationFromEnv("CHAOS_MIN_INTERVAL", defaultMinInterval); err != nil {
		return nil, err
	}
	if cfg.MaxInterval, err = durationFromEnv("CHAOS_MAX_INTERVAL", defaultMaxInterval); err != nil {
		return nil, err
	}
	if cfg.MaxInterval < cfg.MinInterval {
		return nil, fmt.Errorf("CHAOS_MAX_INTERVAL (%s) can't be lower than CHAOS_MIN_INTERVAL (%s)", cfg.MaxInterval, cfg.MinInterval)
	}
	if cfg.Delay, err = durationFromEnv("CHAOS_DELAY", defaultDelay); err != nil {
		return nil, err
	}
	if cfg.MassiveInterval, err = durationFromEnv("CHAOS_MASSIVE_INTERVAL", defaultMassiveInterval); err != nil {
		return nil, err
	}
	if cfg.PingTimeout, err = durationFromEnv("PING_TIMEOUT", defaultPingTimeout); err != nil {
		return nil, err
	}
	if cfg.Seed, err = seedFromEnv("CHAOS_SEED"); err != nil {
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
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%s must be a non negative duration (e.g. 2s), got %q", name, value)
	}
	return d, nil
}

func seedFromEnv(name string) (uint64, error) {
	value := os.Getenv(name)
	if value == "" {
		return uint64(time.Now().UnixNano()), nil
	}
	seed, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be a non negative number, got %q", name, value)
	}
	return seed, nil
}
