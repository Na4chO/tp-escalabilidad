package config

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
)

type Config struct {
	MomHost          string
	MomPort          int
	UserAgent        string
	ImageCacheSize   int
	Partition        int
	DownloadRateMbps float64
	ClientsStateDir  string
	SyncStateDir     string
	Instances        int
	SnapshotInterval int
}

func NewConfig() (*Config, error) {
	momPort, err := strconv.Atoi(os.Getenv("MOM_PORT"))
	if err != nil {
		return nil, errors.New("MOM_PORT environment variable is required and must be a number")
	}

	momHost := os.Getenv("MOM_HOST")
	if momHost == "" {
		return nil, errors.New("MOM_HOST environment variable is required")
	}

	userAgent := os.Getenv("WIKIMEDIA_USER_AGENT")
	if userAgent == "" {
		return nil, errors.New("WIKIMEDIA_USER_AGENT environment variable is required")
	}

	imageCacheSize, err := strconv.Atoi(os.Getenv("IMAGE_CACHE_SIZE"))
	if err != nil {
		return nil, errors.New("IMAGE_CACHE_SIZE environment variable is required and must be a number")
	}

	partition, err := strconv.Atoi(os.Getenv("PARTITION"))
	if err != nil {
		return nil, errors.New("PARTITION environment variable is required and must be a number")
	}

	downloadRateMbps, err := strconv.ParseFloat(os.Getenv("DOWNLOAD_RATE_MBPS"), 64)
	if err != nil || downloadRateMbps <= 0 {
		return nil, errors.New("DOWNLOAD_RATE_MBPS environment variable is required and must be a positive number")
	}

	stateDir := os.Getenv("STATE_DIR")
	if stateDir == "" {
		return nil, errors.New("STATE_DIR environment variable is required")
	}

	instances, err := strconv.Atoi(os.Getenv("INSTANCES"))
	if err != nil || instances < 1 {
		return nil, errors.New("INSTANCES environment variable is required and must be a positive number")
	}

	snapshotInterval, err := strconv.Atoi(os.Getenv("SNAPSHOT_INTERVAL"))
	if err != nil || snapshotInterval < 1 {
		return nil, errors.New("SNAPSHOT_INTERVAL environment variable is required and must be a positive number")
	}

	return &Config{
		ClientsStateDir:  filepath.Join(stateDir, "clients"),
		SyncStateDir:     filepath.Join(stateDir, "sync"),
		Instances:        instances,
		SnapshotInterval: snapshotInterval,
		MomHost:          momHost,
		MomPort:          momPort,
		UserAgent:        userAgent,
		ImageCacheSize:   imageCacheSize,
		Partition:        partition,
		DownloadRateMbps: downloadRateMbps,
	}, nil
}
